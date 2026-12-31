// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use percent_encoding::percent_decode_str;
use sail_catalog::credentials::CatalogCredentials;
use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::lakehouse::{
    BeginTableAccessRequest, LakehouseCapability, LakehouseCommitOutcome, LakehouseCommitRequest,
    LakehouseCreatePlan, LakehouseCreateRequest, StagedTableReplacement, TableAccessSession,
    TableStorageCredentialsRequest, TableStorageCredentialsUpdate,
    plan_lakehouse_create_from_requirement,
};
use sail_catalog::openapi::{REDACTED, can_safely_scrub_header, sanitize_url};
use sail_catalog::provider::{
    AlterDatabaseOptions, AlterTableOptions, CatalogPartitionField, CatalogProvider,
    CreateDatabaseOptions, CreateTableColumnOptions, CreateTableOptions, CreateViewColumnOptions,
    CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions, Namespace,
    PartitionTransform, RegisteredIcebergSnapshot, StageTableOptions, UnregisteredIcebergTable,
    namespace_property_key,
};
use sail_catalog::utils::{get_property, quote_name_if_needed, quote_namespace_if_needed};
use sail_common::utils::http::SAIL_USER_AGENT;
use sail_common_datafusion::catalog::managed::METADATA_LOCATION_KEY;
use sail_common_datafusion::catalog::{
    CapabilityFingerprint, CatalogTableBucketBy, CatalogTableConstraint, CatalogTableSort,
    DatabaseStatus, IcebergRestTableSessionRef, ScanAuthority, StorageCredential,
    TableAccessSessionRef, TableColumnStatus, TableKind, TableStatus, TableStorageCredentials,
    ViewResolutionContext,
};
use sail_iceberg::utils::partition_transform::catalog_partition_field_from_iceberg;
use sail_iceberg::{
    FormatVersion, Literal, NestedField, StructType, arrow_field_to_iceberg, arrow_type_to_iceberg,
    iceberg_field_to_arrow,
};
use tokio::sync::OnceCell;

use crate::credentials::{
    RefreshedStorageCredential, TableS3Defaults, ambient_s3_endpoint_configured,
    extract_table_s3_environment_routes, extract_table_storage_credentials_with_locations,
    is_secret_config_key, is_url_config_key, parent_directory_location,
    remote_signing_enabled as credentials_remote_signing_enabled,
    select_refreshed_storage_credential,
};
use crate::r#gen::{ApiClient, ApiError, PageToken};
use crate::sigv4_state::{SigV4Options, SigV4State};

pub const REST_CATALOG_PROP_URI: &str = "uri";

pub const REST_CATALOG_PROP_WAREHOUSE: &str = "warehouse";

pub const REST_CATALOG_PROP_PREFIX: &str = "prefix";

pub const REST_CATALOG_PROP_NAMESPACE_SEPARATOR: &str = "namespace-separator";

pub const REST_CATALOG_PROP_ACCESS_DELEGATION: &str = "access-delegation";

pub const REST_CATALOG_PROP_PAGE_SIZE: &str = "rest-page-size";

/// Upper-bound `pageSize` sent alongside an empty `pageToken` when retrying a list request
/// whose unpaginated first call was rejected with `400 Bad Request` (for example Apache Polaris
/// with `LIST_PAGINATION_MAX_PAGE_SIZE` configured). Servers cap `pageSize` to their own limit.
const REST_CATALOG_FALLBACK_PAGE_SIZE: i32 = 1000;

pub const REST_CATALOG_PROP_HEADER_PREFIX: &str = "header.";

const REST_CATALOG_DEFAULT_NAMESPACE_SEPARATOR: &str = "\x1F";
const REST_CATALOG_PROP_HEADER_ACCESS_DELEGATION: &str = "header.X-Iceberg-Access-Delegation";
const REST_ACCESS_DELEGATION_NONE: &str = "none";
const REST_ACCESS_DELEGATION_VENDED_CREDENTIALS: &str = "vended-credentials";
const REST_TABLE_SCAN_PLANNING_MODE_KEY: &str = "scan-planning-mode";
const LOAD_CREDENTIALS_ENDPOINT: &str =
    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials";
const LOAD_CREDENTIALS_ENDPOINT_NO_PREFIX: &str =
    "GET /v1/namespaces/{namespace}/tables/{table}/credentials";
const UPDATE_NAMESPACE_PROPERTIES_ENDPOINT: &str =
    "POST /v1/{prefix}/namespaces/{namespace}/properties";
const UPDATE_NAMESPACE_PROPERTIES_ENDPOINT_NO_PREFIX: &str =
    "POST /v1/namespaces/{namespace}/properties";
const RENAME_VIEW_ENDPOINT: &str = "POST /v1/{prefix}/views/rename";
const RENAME_VIEW_ENDPOINT_NO_PREFIX: &str = "POST /v1/views/rename";
const REGISTER_VIEW_ENDPOINT: &str = "POST /v1/{prefix}/namespaces/{namespace}/register-view";
const REGISTER_VIEW_ENDPOINT_NO_PREFIX: &str = "POST /v1/namespaces/{namespace}/register-view";
const UNREGISTER_TABLE_ENDPOINT: &str =
    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/unregister";
const UNREGISTER_TABLE_ENDPOINT_NO_PREFIX: &str =
    "POST /v1/namespaces/{namespace}/tables/{table}/unregister";
const MAX_CACHED_TABLE_S3_DEFAULTS: usize = 1024;

type TableS3DefaultsKey = (Vec<String>, String);

#[derive(Default)]
struct TableS3DefaultsCacheInner {
    entries: HashMap<TableS3DefaultsKey, TableS3Defaults>,
    order: VecDeque<TableS3DefaultsKey>,
}

/// Keep table-level S3 settings across `/credentials` refreshes. An empty entry
/// means we have loaded this table and it has no overrides.
#[derive(Default)]
struct TableS3DefaultsCache {
    inner: Mutex<TableS3DefaultsCacheInner>,
}

impl TableS3DefaultsCache {
    fn key(database: &Namespace, table: &str) -> TableS3DefaultsKey {
        (Vec::<String>::from(database.clone()), table.to_string())
    }

    fn get(&self, database: &Namespace, table: &str) -> Option<TableS3Defaults> {
        let key = Self::key(database, table);
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.entries.get(&key).cloned()
    }

    fn record(
        &self,
        database: &Namespace,
        table: &str,
        table_config: Option<&HashMap<String, String>>,
    ) {
        let key = Self::key(database, table);
        let value = TableS3Defaults::from_config(table_config);
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(existing) = guard.entries.get_mut(&key) {
            *existing = value;
            return;
        }
        while guard.entries.len() >= MAX_CACHED_TABLE_S3_DEFAULTS {
            let Some(evicted) = guard.order.pop_front() else {
                break;
            };
            guard.entries.remove(&evicted);
        }
        guard.order.push_back(key.clone());
        guard.entries.insert(key, value);
    }

    fn remove_table(&self, database: &Namespace, table: &str) {
        let key = Self::key(database, table);
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.entries.remove(&key).is_some() {
            guard.order.retain(|existing| existing != &key);
        }
    }

    fn remove_namespace(&self, database: &Namespace) {
        let ns = Vec::<String>::from(database.clone());
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.entries.retain(|(entry_ns, _), _| entry_ns != &ns);
        guard.order.retain(|(entry_ns, _)| entry_ns != &ns);
    }
}

struct RedactedProperties<'a>(&'a HashMap<String, String>);

impl fmt::Debug for RedactedProperties<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut entries: Vec<(&String, &String)> = self.0.iter().collect();
        entries.sort_unstable_by_key(|(key, _)| *key);
        let mut map = f.debug_map();
        for (key, value) in entries {
            if is_secret_config_key(key) {
                map.entry(key, &REDACTED);
            } else if is_url_config_key(key) {
                map.entry(key, &sanitize_url(value));
            } else {
                map.entry(key, value);
            }
        }
        map.finish()
    }
}

fn normalize_catalog_endpoint(raw: &str) -> Option<String> {
    let mut parts = raw.split_whitespace();
    let method = parts.next()?;
    let path = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    Some(format!("{} {}", method.to_ascii_uppercase(), path))
}

fn strip_header_property_name(key: &str) -> Option<&str> {
    let (prefix, name) = key.split_at_checked(REST_CATALOG_PROP_HEADER_PREFIX.len())?;
    prefix
        .eq_ignore_ascii_case(REST_CATALOG_PROP_HEADER_PREFIX)
        .then_some(name)
}

pub(crate) fn is_reserved_custom_header(name: &str) -> bool {
    let trimmed = name.trim();
    trimmed.eq_ignore_ascii_case("authorization")
        || trimmed.eq_ignore_ascii_case("proxy-authorization")
        || trimmed.eq_ignore_ascii_case("host")
        || trimmed.eq_ignore_ascii_case("content-length")
        || trimmed.eq_ignore_ascii_case("content-type")
        || trimmed.eq_ignore_ascii_case("transfer-encoding")
        || trimmed.eq_ignore_ascii_case("connection")
        || trimmed.eq_ignore_ascii_case("idempotency-key")
        || trimmed.eq_ignore_ascii_case("user-agent")
        || trimmed.eq_ignore_ascii_case("accept")
        || trimmed.eq_ignore_ascii_case("x-iceberg-access-delegation")
}

pub(crate) fn validate_custom_header(
    name: &str,
    value: &str,
) -> CatalogResult<(reqwest::header::HeaderName, reqwest::header::HeaderValue)> {
    let trimmed_name = name.trim();
    if trimmed_name.is_empty() || trimmed_name != name {
        return Err(CatalogError::InvalidArgument(format!(
            "Invalid Iceberg REST catalog custom header name '{name}'"
        )));
    }
    if is_reserved_custom_header(trimmed_name) {
        return Err(CatalogError::InvalidArgument(format!(
            "Iceberg REST catalog custom header '{trimmed_name}' is reserved and cannot be configured via 'headers'"
        )));
    }
    let header_name =
        reqwest::header::HeaderName::from_bytes(trimmed_name.as_bytes()).map_err(|e| {
            CatalogError::InvalidArgument(format!(
                "Invalid Iceberg REST catalog custom header name '{trimmed_name}': {e}"
            ))
        })?;
    let mut header_value = reqwest::header::HeaderValue::from_str(value).map_err(|e| {
        CatalogError::InvalidArgument(format!(
            "Invalid Iceberg REST catalog custom header value for '{trimmed_name}': {e}"
        ))
    })?;
    header_value.set_sensitive(true);
    Ok((header_name, header_value))
}

pub fn validate_custom_headers(
    headers: &std::collections::BTreeMap<String, secrecy::SecretString>,
) -> CatalogResult<Vec<(reqwest::header::HeaderName, reqwest::header::HeaderValue)>> {
    use secrecy::ExposeSecret;

    let mut seen = HashSet::new();
    let mut validated = Vec::with_capacity(headers.len());
    for (name, value) in headers {
        let (header_name, header_value) = validate_custom_header(name, value.expose_secret())?;
        if !seen.insert(header_name.as_str().to_string()) {
            return Err(CatalogError::InvalidArgument(format!(
                "Duplicate Iceberg REST catalog custom header '{name}' (header names are case-insensitive)"
            )));
        }
        validated.push((header_name, header_value));
    }
    Ok(validated)
}

/// Merges one Iceberg REST config layer into `target`, folding both `access-delegation`
/// and case-insensitive `header.X-Iceberg-Access-Delegation` into canonical
/// `access-delegation` within the layer so strict `defaults -> client -> overrides`
/// precedence (`ConfigResponse.java`) applies uniformly across both keys.
/// Other `header.<name>` properties are canonicalized to lowercase header names so
/// case-insensitive overrides apply cleanly across layers.
/// When `skip_access_delegation` is `true`, both access-delegation keys are ignored.
fn merge_config_layer(
    target: &mut HashMap<String, String>,
    layer: HashMap<String, String>,
    skip_uri: bool,
    skip_access_delegation: bool,
) {
    let mut layer_direct_delegation: Option<String> = None;
    let mut layer_header_delegation: Option<(String, String)> = None;

    for (key, value) in layer {
        if skip_uri && key == REST_CATALOG_PROP_URI {
            continue;
        }
        if key == REST_CATALOG_PROP_ACCESS_DELEGATION {
            if !skip_access_delegation {
                layer_direct_delegation = Some(value);
            }
            continue;
        }
        if key.eq_ignore_ascii_case(REST_CATALOG_PROP_HEADER_ACCESS_DELEGATION) {
            if !skip_access_delegation {
                let prefer = match &layer_header_delegation {
                    None => true,
                    Some((existing_key, _)) => {
                        key == REST_CATALOG_PROP_HEADER_ACCESS_DELEGATION
                            || (existing_key != REST_CATALOG_PROP_HEADER_ACCESS_DELEGATION
                                && key < *existing_key)
                    }
                };
                if prefer {
                    layer_header_delegation = Some((key, value));
                }
            }
            continue;
        }
        if let Some(header_name) = strip_header_property_name(&key) {
            let canonical_key = format!(
                "{REST_CATALOG_PROP_HEADER_PREFIX}{}",
                header_name.to_ascii_lowercase()
            );
            target.insert(canonical_key, value);
            continue;
        }
        target.insert(key, value);
    }

    if let Some(value) =
        layer_direct_delegation.or_else(|| layer_header_delegation.map(|(_, value)| value))
    {
        target.insert(REST_CATALOG_PROP_ACCESS_DELEGATION.to_string(), value);
    }
}

// TODO: Further properties and configurations may be needed from:
//  - https://iceberg.apache.org/docs/nightly/configuration/#catalog-properties
//  - https://iceberg.apache.org/docs/nightly/spark-configuration/
#[derive(Clone)]
pub struct CatalogConfig<'a> {
    properties: Cow<'a, HashMap<String, String>>,
    endpoints: Option<HashSet<String>>,
}

impl fmt::Debug for CatalogConfig<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CatalogConfig")
            .field("properties", &RedactedProperties(self.properties.as_ref()))
            .field("endpoints", &self.endpoints)
            .finish()
    }
}

impl<'a> CatalogConfig<'a> {
    fn from_single_layer(properties: Cow<'a, HashMap<String, String>>) -> Self {
        Self {
            properties,
            endpoints: None,
        }
    }
}

impl CatalogConfig<'_> {
    fn uri(&self) -> Option<String> {
        self.properties
            .get(REST_CATALOG_PROP_URI)
            .cloned()
            .map(|value| value.trim_end_matches('/').to_string())
            .filter(|value| !value.is_empty())
    }

    fn warehouse(&self) -> Option<String> {
        self.properties
            .get(REST_CATALOG_PROP_WAREHOUSE)
            .map(|value| value.trim().trim_end_matches('/').to_string())
            .filter(|value| !value.is_empty())
    }

    fn prefix(&self) -> Option<&str> {
        self.properties
            .get(REST_CATALOG_PROP_PREFIX)
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
    }

    fn namespace_separator(&self) -> CatalogResult<String> {
        let separator = self
            .properties
            .get(REST_CATALOG_PROP_NAMESPACE_SEPARATOR)
            .map(|value| value.trim());

        match separator {
            Some("") | None => Ok(REST_CATALOG_DEFAULT_NAMESPACE_SEPARATOR.to_string()),
            Some(separator) => percent_decode_str(separator)
                .decode_utf8()
                .map(|s| s.into_owned())
                .map_err(|e| {
                    CatalogError::InvalidArgument(format!(
                        "{REST_CATALOG_PROP_NAMESPACE_SEPARATOR} must be valid URL-encoded UTF-8: {e}"
                    ))
                }),
        }
    }

    /// The value of the `X-Iceberg-Access-Delegation` header sent when loading, creating,
    /// or staging a table. `None` means the header is not sent.
    fn access_delegation(&self) -> Option<&str> {
        let raw = self
            .properties
            .get(REST_CATALOG_PROP_ACCESS_DELEGATION)
            .or_else(|| {
                self.properties
                    .get(REST_CATALOG_PROP_HEADER_ACCESS_DELEGATION)
            })
            .or_else(|| {
                self.properties
                    .iter()
                    .filter(|(key, _)| {
                        key.eq_ignore_ascii_case(REST_CATALOG_PROP_HEADER_ACCESS_DELEGATION)
                    })
                    .min_by(|(a, _), (b, _)| a.cmp(b))
                    .map(|(_, value)| value)
            })?;
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.eq_ignore_ascii_case(REST_ACCESS_DELEGATION_NONE) {
            None
        } else {
            Some(trimmed)
        }
    }

    /// Returns whether the catalog advertised `endpoint` in `/v1/config` `endpoints`.
    /// `None` means the server did not advertise an explicit endpoint list.
    fn supports_endpoint(&self, with_prefix: &str, without_prefix: &str) -> Option<bool> {
        self.endpoints
            .as_ref()
            .map(|endpoints| endpoints.contains(with_prefix) || endpoints.contains(without_prefix))
    }

    /// Returns whether the catalog advertised `loadCredentials` in `/v1/config` `endpoints`.
    /// `None` means the server did not advertise an explicit endpoint list.
    fn supports_load_credentials(&self) -> Option<bool> {
        self.supports_endpoint(
            LOAD_CREDENTIALS_ENDPOINT,
            LOAD_CREDENTIALS_ENDPOINT_NO_PREFIX,
        )
    }

    /// Converts a `Namespace` into a string representation for the REST API URL.
    fn namespace_string(&self, database: &Namespace) -> CatalogResult<String> {
        let separator = self.namespace_separator()?;
        let mut result = database.head.to_string();
        for s in &database.tail {
            result.push_str(&separator);
            result.push_str(s.as_ref());
        }
        Ok(result)
    }

    // The shared scrubber skips short standalone secrets and non-ASCII HeaderValues.
    fn suppress_error_details(&self) -> bool {
        self.properties.iter().any(|(key, value)| {
            strip_header_property_name(key).is_some_and(|name| {
                !is_reserved_custom_header(name) && !can_safely_scrub_header(name, value)
            })
        })
    }

    /// Custom HTTP headers derived from non-reserved `header.<name>` properties.
    fn custom_headers(
        &self,
    ) -> CatalogResult<Vec<(reqwest::header::HeaderName, reqwest::header::HeaderValue)>> {
        let mut entries: Vec<(&str, &str)> = self
            .properties
            .iter()
            .filter_map(|(key, value)| {
                let name = strip_header_property_name(key)?;
                if is_reserved_custom_header(name) {
                    return None;
                }
                Some((name, value.as_str()))
            })
            .collect();
        entries.sort_unstable_by_key(|(a, _)| *a);
        let mut headers = Vec::with_capacity(entries.len());
        for (name, value) in entries {
            headers.push(validate_custom_header(name, value)?);
        }
        Ok(headers)
    }

    fn page_size(&self) -> CatalogResult<Option<i32>> {
        match self
            .properties
            .get(REST_CATALOG_PROP_PAGE_SIZE)
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
        {
            None => Ok(None),
            Some(value) => {
                let page_size = value.parse::<i32>().map_err(|_| {
                    CatalogError::InvalidArgument(format!(
                        "{REST_CATALOG_PROP_PAGE_SIZE} must be a positive 32-bit integer: {value}"
                    ))
                })?;
                if page_size <= 0 {
                    return Err(CatalogError::InvalidArgument(format!(
                        "{REST_CATALOG_PROP_PAGE_SIZE} must be a positive 32-bit integer: {value}"
                    )));
                }
                Ok(Some(page_size))
            }
        }
    }
}

#[derive(Clone)]
pub struct IcebergRestCatalogOptions {
    pub credentials: Arc<dyn CatalogCredentials>,
    pub properties: HashMap<String, String>,
    pub sigv4: Option<SigV4Options>,
    pub vended_credentials: bool,
}

impl fmt::Debug for IcebergRestCatalogOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergRestCatalogOptions")
            .field("credentials", &REDACTED)
            .field("properties", &RedactedProperties(&self.properties))
            .field("sigv4", &self.sigv4)
            .field("vended_credentials", &self.vended_credentials)
            .finish()
    }
}

/// Provider for Apache Iceberg REST Catalog.
pub struct IcebergRestCatalogProvider {
    name: String,
    options: IcebergRestCatalogOptions,
    http_client: reqwest::Client,
    resolved_catalog_config: OnceCell<CatalogConfig<'static>>,
    sigv4_state: OnceCell<SigV4State>,
    load_credentials_unsupported: AtomicBool,
    stage_create_unsupported: AtomicBool,
    onelake: bool,
    table_s3_defaults: TableS3DefaultsCache,
}

fn namespace_properties(properties: Vec<(String, String)>) -> HashMap<String, String> {
    properties
        .into_iter()
        .map(|(key, value)| (namespace_property_key(&key).to_owned(), value))
        .collect()
}

fn namespace_property(properties: &HashMap<String, String>, key: &str) -> Option<String> {
    properties
        .get(key)
        .or_else(|| {
            properties
                .iter()
                .filter(|(name, _)| namespace_property_key(name) == key)
                .min_by_key(|(name, _)| *name)
                .map(|(_, value)| value)
        })
        .cloned()
}

impl IcebergRestCatalogProvider {
    pub fn new(name: String, options: IcebergRestCatalogOptions) -> CatalogResult<Self> {
        let mut seen_custom_headers = HashSet::new();
        for (key, value) in &options.properties {
            if let Some(header_name) = strip_header_property_name(key) {
                if header_name.eq_ignore_ascii_case("x-iceberg-access-delegation") {
                    continue;
                }
                let (parsed_name, _) = validate_custom_header(header_name, value)?;
                if !seen_custom_headers.insert(parsed_name.as_str().to_string()) {
                    return Err(CatalogError::InvalidArgument(format!(
                        "Duplicate Iceberg REST catalog custom header '{header_name}' (header names are case-insensitive)"
                    )));
                }
            }
        }
        let http_client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| CatalogError::External(format!("failed to build HTTP client: {e}")))?;
        Ok(Self {
            name,
            options,
            http_client,
            resolved_catalog_config: OnceCell::new(),
            sigv4_state: OnceCell::new(),
            load_credentials_unsupported: AtomicBool::new(false),
            stage_create_unsupported: AtomicBool::new(false),
            onelake: false,
            table_s3_defaults: TableS3DefaultsCache::default(),
        })
    }

    /// OneLake rejects staged creates and can temporarily reject table lookups
    /// while a concurrent create is becoming visible.
    pub fn with_onelake_compatibility(mut self) -> Self {
        self.onelake = true;
        self.stage_create_unsupported.store(true, Ordering::Relaxed);
        self
    }

    async fn configuration(
        catalog_config: &CatalogConfig<'_>,
        credentials: &Arc<dyn CatalogCredentials>,
        http_client: reqwest::Client,
        sigv4_state: Option<&SigV4State>,
    ) -> CatalogResult<(ApiClient, Option<String>)> {
        let base_path = catalog_config.uri().ok_or_else(|| {
            CatalogError::InvalidArgument(format!(
                "Iceberg REST catalog property '{REST_CATALOG_PROP_URI}' is required"
            ))
        })?;
        let mut headers = reqwest::header::HeaderMap::new();
        for (name, value) in catalog_config.custom_headers()? {
            headers.insert(name, value);
        }
        headers.insert(
            reqwest::header::USER_AGENT,
            reqwest::header::HeaderValue::from_static(SAIL_USER_AGENT),
        );
        let credential = credentials.retrieve().await?;
        if let Some(credential) = credential.as_deref() {
            let scheme = credentials.scheme();
            let mut header = reqwest::header::HeaderValue::from_str(&format!(
                "{scheme} {credential}"
            ))
            .map_err(|e| {
                CatalogError::External(format!("Failed to create header value from token: {e}"))
            })?;
            header.set_sensitive(true);
            headers.insert(reqwest::header::AUTHORIZATION, header);
        }
        let client = ApiClient::new(base_path, http_client, headers);

        let client = if let Some(sigv4_state) = sigv4_state {
            client.with_signer(Arc::new(sigv4_state.new_request_signer().await?))
        } else {
            client
        };
        Ok((client, credential))
    }

    async fn sigv4_state(&self) -> CatalogResult<Option<&SigV4State>> {
        if let Some(options) = &self.options.sigv4 {
            let state = self
                .sigv4_state
                .get_or_try_init(|| SigV4State::from_options(options))
                .await?;
            Ok(Some(state))
        } else {
            Ok(None)
        }
    }

    async fn with_auth_retry<T, E, F, Fut>(&self, call: F) -> CatalogResult<Result<T, ApiError<E>>>
    where
        F: Fn(ApiClient) -> Fut,
        Fut: std::future::Future<Output = Result<T, ApiError<E>>>,
    {
        let config = self.resolved_catalog_config().await?;
        self.with_config_auth_retry(config, call).await
    }

    /// Bootstrap and regular requests use different catalog configurations.
    /// Resolve credentials for each attempt and invalidate every rejected token,
    /// including one rejected on the single allowed retry.
    async fn with_config_auth_retry<T, E, F, Fut>(
        &self,
        config: &CatalogConfig<'_>,
        call: F,
    ) -> CatalogResult<Result<T, ApiError<E>>>
    where
        F: Fn(ApiClient) -> Fut,
        Fut: std::future::Future<Output = Result<T, ApiError<E>>>,
    {
        let mut retried = false;
        loop {
            let (client, token) = Self::configuration(
                config,
                &self.options.credentials,
                self.http_client.clone(),
                self.sigv4_state().await?,
            )
            .await?;
            let mut result = call(client).await;
            // Glue needs both type and message to distinguish missing tables from
            // missing namespaces. Suppress only rendering, including during bootstrap.
            if let Err(error) = &mut result
                && config.suppress_error_details()
            {
                match error {
                    ApiError::Response(response) => response.suppress_details = true,
                    ApiError::Unknown(response) => response.suppress_details = true,
                    ApiError::Sign(_) | ApiError::Request(_) => {}
                }
            }
            if !matches!(
                &result,
                Err(e) if matches!(
                    e.status().map(|s| s.as_u16()),
                    Some(401 | 419)
                )
            ) {
                return Ok(result);
            }
            if let Some(rejected) = token.as_deref() {
                self.options.credentials.invalidate(rejected).await;
            }
            if retried {
                return Ok(result);
            }
            retried = true;
        }
    }

    /// Collect all pages of a paginated REST list endpoint.
    ///
    /// When `page_size` is configured (`rest-page-size`), the first request sends an empty
    /// `pageToken` alongside `pageSize` to explicitly opt in to pagination as required by
    /// the Iceberg REST specification. When `page_size` is `None`, the first request omits
    /// both parameters, while still following `next-page-token` if the server paginates by
    /// default. If the server rejects an unpaginated first request with `400 Bad Request`
    /// (for example Apache Polaris when `LIST_PAGINATION_MAX_PAGE_SIZE` is configured and
    /// the listing exceeds the limit), Sail retries once starting with an empty `pageToken`.
    ///
    /// Pagination stops when `next-page-token` is `None` (absent or `null`) or empty. A
    /// repeated `next-page-token` within the same listing is rejected to prevent infinite loops.
    async fn collect_paginated<Item, Resp, Err, Fetch, Fut, Extract>(
        &self,
        operation: &str,
        page_size: Option<i32>,
        fetch_page: Fetch,
        extract_page: Extract,
    ) -> CatalogResult<Result<Vec<Item>, ApiError<Err>>>
    where
        Fetch: Fn(ApiClient, Option<PageToken>, Option<i32>) -> Fut,
        Fut: std::future::Future<Output = Result<crate::r#gen::Response<Resp>, ApiError<Err>>>,
        Extract: Fn(Resp) -> (Option<Vec<Item>>, Option<Box<PageToken>>),
    {
        let mut items = Vec::new();
        let mut effective_page_size = page_size;
        let mut page_token = effective_page_size.map(|_| PageToken(String::new()));
        let mut seen_tokens = HashSet::new();
        let mut retried_with_pagination = false;

        loop {
            let current_token = page_token.clone();
            let current_page_size = effective_page_size;
            let response = match self
                .with_auth_retry(|client| {
                    let token = current_token.clone();
                    fetch_page(client, token, current_page_size)
                })
                .await?
            {
                Ok(response) => response.inner,
                Err(error)
                    if current_token.is_none()
                        && current_page_size.is_none()
                        && !retried_with_pagination
                        && error.status() == Some(reqwest::StatusCode::BAD_REQUEST) =>
                {
                    retried_with_pagination = true;
                    effective_page_size = Some(REST_CATALOG_FALLBACK_PAGE_SIZE);
                    page_token = Some(PageToken(String::new()));
                    continue;
                }
                Err(error) => return Ok(Err(error)),
            };

            let (page_items, next_page_token) = extract_page(response);
            if let Some(page_items) = page_items {
                items.extend(page_items);
            }

            match next_page_token.map(|token| *token) {
                None => break,
                Some(token) if token.0.is_empty() => break,
                Some(token) => {
                    if !seen_tokens.insert(token.0.clone()) {
                        return Err(CatalogError::External(format!(
                            "Iceberg REST catalog returned duplicate next-page-token while listing {operation}"
                        )));
                    }
                    page_token = Some(token);
                }
            }
        }

        Ok(Ok(items))
    }

    async fn list_all_namespaces(
        &self,
        catalog_config: &CatalogConfig<'_>,
        parent: Option<String>,
    ) -> CatalogResult<
        Result<Vec<crate::r#gen::Namespace>, ApiError<crate::r#gen::ListNamespacesError>>,
    > {
        let prefix = catalog_config.prefix().map(ToOwned::to_owned);
        let page_size = catalog_config.page_size()?;
        self.collect_paginated(
            "namespaces",
            page_size,
            |client, page_token, page_size| {
                let prefix = prefix.clone();
                let parent = parent.clone();
                async move {
                    client
                        .list_namespaces(prefix, page_token, page_size, parent)
                        .await
                }
            },
            |response| (response.namespaces, response.next_page_token),
        )
        .await
    }

    async fn list_all_table_identifiers(
        &self,
        catalog_config: &CatalogConfig<'_>,
        namespace: String,
    ) -> CatalogResult<
        Result<Vec<crate::r#gen::TableIdentifier>, ApiError<crate::r#gen::ListTablesError>>,
    > {
        let prefix = catalog_config.prefix().map(ToOwned::to_owned);
        let page_size = catalog_config.page_size()?;
        self.collect_paginated(
            "tables",
            page_size,
            |client, page_token, page_size| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                async move {
                    client
                        .list_tables(prefix, namespace, page_token, page_size)
                        .await
                }
            },
            |response| (response.identifiers, response.next_page_token),
        )
        .await
    }

    async fn list_all_view_identifiers(
        &self,
        catalog_config: &CatalogConfig<'_>,
        namespace: String,
    ) -> CatalogResult<
        Result<Vec<crate::r#gen::TableIdentifier>, ApiError<crate::r#gen::ListViewsError>>,
    > {
        let prefix = catalog_config.prefix().map(ToOwned::to_owned);
        let page_size = catalog_config.page_size()?;
        self.collect_paginated(
            "views",
            page_size,
            |client, page_token, page_size| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                async move {
                    client
                        .list_views(prefix, namespace, page_token, page_size)
                        .await
                }
            },
            |response| (response.identifiers, response.next_page_token),
        )
        .await
    }

    fn commit_state_is_unknown<E>(error: &ApiError<E>) -> bool {
        match error.status() {
            Some(status) => matches!(status.as_u16(), 500 | 502 | 503 | 504) || status.is_success(),
            // A malformed success response or a lost response may follow a successful commit.
            // Builder and connection failures happen before the request reaches the server.
            None => match error {
                ApiError::Request(error) => !error.is_builder() && !error.is_connect(),
                _ => false,
            },
        }
    }

    // Merge the local catalog config with the [`crate::r#gen::CatalogConfig`] fetched from the REST server.
    // This only happens once, then the result is cached.
    async fn resolved_catalog_config(&self) -> CatalogResult<&CatalogConfig<'static>> {
        self.resolved_catalog_config
            .get_or_try_init(|| async {
                let catalog_config =
                    CatalogConfig::from_single_layer(Cow::Borrowed(&self.options.properties));
                let warehouse = catalog_config.warehouse();
                let config = self
                    .with_config_auth_retry(&catalog_config, |client| {
                        let warehouse = warehouse.clone();
                        async move { client.get_config(warehouse).await }
                    })
                    .await?
                    .map(|response| response.inner)
                    .map_err(|e| {
                        Self::map_http_status_error(
                            e.status(),
                            format!("Failed to load config: {e}"),
                        )
                    })?;

                let mut properties = HashMap::new();
                if self.options.vended_credentials {
                    properties.insert(
                        REST_CATALOG_PROP_ACCESS_DELEGATION.to_string(),
                        REST_ACCESS_DELEGATION_VENDED_CREDENTIALS.to_string(),
                    );
                }
                let skip_server_access_delegation = !self.options.vended_credentials;
                merge_config_layer(
                    &mut properties,
                    config.defaults,
                    true,
                    skip_server_access_delegation,
                );
                merge_config_layer(
                    &mut properties,
                    self.options.properties.clone(),
                    false,
                    false,
                );
                merge_config_layer(
                    &mut properties,
                    config.overrides,
                    false,
                    skip_server_access_delegation,
                );

                let endpoints = config
                    .endpoints
                    .filter(|endpoints| !endpoints.is_empty())
                    .map(|endpoints| {
                        endpoints
                            .into_iter()
                            .filter_map(|endpoint| normalize_catalog_endpoint(&endpoint))
                            .collect::<HashSet<_>>()
                    })
                    .filter(|endpoints| !endpoints.is_empty());

                Ok::<_, CatalogError>(CatalogConfig {
                    properties: Cow::Owned(properties),
                    endpoints,
                })
            })
            .await
    }

    async fn load_table_result(
        &self,
        database: &Namespace,
        table: &str,
        access_delegation: Option<&str>,
    ) -> CatalogResult<crate::r#gen::LoadTableResult> {
        let catalog_config = self.resolved_catalog_config().await?;
        let prefix = catalog_config.prefix().map(ToOwned::to_owned);
        let namespace = catalog_config.namespace_string(database)?;
        let table_name = table.to_string();
        let access_delegation = access_delegation.map(ToOwned::to_owned);
        let load = |client: ApiClient| {
            let prefix = prefix.clone();
            let namespace = namespace.clone();
            let table_name = table_name.clone();
            let access_delegation = access_delegation.clone();
            async move {
                client
                    .load_table(prefix, namespace, table_name, access_delegation, None, None)
                    .await
            }
        };
        let mut response = self.with_auth_retry(&load).await?;
        // OneLake returns this specific 400 during concurrent creation. Retry only
        // this read once, keeping the same table and access delegation.
        if self.onelake
            && let Err(error) = &response
            && error.status() == Some(reqwest::StatusCode::BAD_REQUEST)
            && error.error_type() == Some("BadRequestException")
            && error.message() == Some("Malformed request")
        {
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            response = self.with_auth_retry(load).await?;
        }
        let result = response.map(|response| response.inner).map_err(|error| {
            if error.status() == Some(reqwest::StatusCode::NOT_FOUND)
                && let Some(error_type) = error.error_type()
                && let Some(not_found) =
                    Self::map_not_found_error(database, table, error_type, error.message())
            {
                return not_found;
            }
            let message = format!(
                "Failed to load table {}.{}: {}",
                quote_namespace_if_needed(database),
                quote_name_if_needed(table),
                self.sanitized_api_error(&error)
            );
            // A Glue REST namespace rejection can identify a relation suffix.
            // Other bad requests must not redirect a lookup to a different table.
            if error.status() == Some(reqwest::StatusCode::BAD_REQUEST)
                && !database.tail.is_empty()
                && error.message().is_some_and(|message| {
                    let message = message.trim().trim_end_matches('.');
                    message.eq_ignore_ascii_case("invalid namespace name")
                        || message.eq_ignore_ascii_case("invalid database name")
                })
            {
                return CatalogError::InvalidNamespace(message);
            }
            Self::map_http_status_error(error.status(), message)
        })?;
        if self.options.vended_credentials && access_delegation.is_some() {
            self.table_s3_defaults
                .record(database, table, result.config.as_ref());
        }
        Ok(result)
    }

    fn map_not_found_error(
        database: &Namespace,
        table: &str,
        error_type: &str,
        error_message: Option<&str>,
    ) -> Option<CatalogError> {
        let table_not_found = || {
            CatalogError::NotFound(
                CatalogObject::Table,
                format!(
                    "{}.{}",
                    quote_namespace_if_needed(database),
                    quote_name_if_needed(table)
                ),
            )
        };
        let namespace_not_found = || {
            CatalogError::NotFound(
                CatalogObject::Namespace,
                quote_namespace_if_needed(database),
            )
        };
        let error_type = error_type.trim();
        if error_type.eq_ignore_ascii_case("NoSuchTableException")
            || error_type.eq_ignore_ascii_case("NoSuchIcebergTableException")
        {
            Some(table_not_found())
        } else if error_type.eq_ignore_ascii_case("NoSuchNamespaceException") {
            Some(namespace_not_found())
        } else if error_type.eq_ignore_ascii_case("EntityNotFoundException") {
            // Glue uses one error type for multiple entities. Only a missing
            // table can authorize a staged create, so match the requested name.
            let message = error_message?.trim().trim_end_matches('.');
            let (entity, detail) = message.split_once(' ')?;
            let missing = |name: &str| {
                detail.eq_ignore_ascii_case("not found")
                    || detail.eq_ignore_ascii_case(&format!("{name} not found"))
            };
            if entity.eq_ignore_ascii_case("table") && missing(table) {
                Some(table_not_found())
            } else if (entity.eq_ignore_ascii_case("database")
                || entity.eq_ignore_ascii_case("namespace"))
                && missing(&Vec::<String>::from(database.clone()).join("."))
            {
                Some(namespace_not_found())
            } else {
                None
            }
        } else {
            None
        }
    }

    fn map_http_status_error(status: Option<reqwest::StatusCode>, message: String) -> CatalogError {
        match status {
            Some(reqwest::StatusCode::UNAUTHORIZED) => CatalogError::Unauthorized(message),
            Some(reqwest::StatusCode::FORBIDDEN) => CatalogError::Forbidden(message),
            Some(status) if status.as_u16() == 419 => CatalogError::AuthExpired(message),
            Some(reqwest::StatusCode::TOO_MANY_REQUESTS) => CatalogError::RateLimited(message),
            _ => CatalogError::External(message),
        }
    }

    fn is_stage_create_unsupported<E>(error: &ApiError<E>) -> bool {
        matches!(
            error.status(),
            Some(reqwest::StatusCode::NOT_IMPLEMENTED | reqwest::StatusCode::NOT_ACCEPTABLE)
        )
    }

    fn is_endpoint_unsupported_status(status: Option<reqwest::StatusCode>) -> bool {
        matches!(
            status,
            Some(
                reqwest::StatusCode::METHOD_NOT_ALLOWED
                    | reqwest::StatusCode::NOT_ACCEPTABLE
                    | reqwest::StatusCode::NOT_IMPLEMENTED
            )
        )
    }

    fn require_endpoint(
        &self,
        config: &CatalogConfig<'_>,
        with_prefix: &str,
        without_prefix: &str,
        operation: &str,
    ) -> CatalogResult<()> {
        if config.supports_endpoint(with_prefix, without_prefix) == Some(false) {
            return Err(CatalogError::NotSupported(format!(
                "Iceberg REST catalog '{}' does not advertise support for {operation} ({with_prefix})",
                self.name
            )));
        }
        Ok(())
    }

    fn unsupported_endpoint_error<E>(&self, operation: &str, error: &ApiError<E>) -> CatalogError {
        CatalogError::NotSupported(format!(
            "Iceberg REST catalog '{}' does not support {operation}: {}",
            self.name,
            self.sanitized_api_error(error)
        ))
    }

    fn is_unsupported_404_error<E>(error: &ApiError<E>) -> bool {
        match error.error_type().map(str::trim).filter(|t| !t.is_empty()) {
            None => true,
            Some(error_type) => {
                error_type.eq_ignore_ascii_case("UnsupportedOperationException")
                    || error_type.eq_ignore_ascii_case("NotImplementedException")
            }
        }
    }

    fn is_entity_not_found_namespace_message(error_message: Option<&str>) -> bool {
        error_message.is_some_and(|message| {
            let first = message.split_whitespace().next().unwrap_or("");
            first.eq_ignore_ascii_case("database") || first.eq_ignore_ascii_case("namespace")
        })
    }

    fn message_mentions_namespace(message: &str, namespace: &Namespace) -> bool {
        let plain = Vec::<String>::from(namespace.clone()).join(".");
        let quoted = quote_namespace_if_needed(namespace);
        message
            .split(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | '`')))
            .filter(|token| !token.is_empty())
            .any(|token| {
                let trimmed = token.trim_end_matches('.');
                trimmed.eq_ignore_ascii_case(&plain) || trimmed.eq_ignore_ascii_case(&quoted)
            })
    }

    fn resolve_missing_rename_namespace(
        source: &Namespace,
        destination: &Namespace,
        error_message: Option<&str>,
    ) -> String {
        if source == destination {
            return quote_namespace_if_needed(source);
        }
        if let Some(message) = error_message {
            let mentions_src = Self::message_mentions_namespace(message, source);
            let mentions_dst = Self::message_mentions_namespace(message, destination);
            if mentions_src && !mentions_dst {
                return quote_namespace_if_needed(source);
            }
            if mentions_dst && !mentions_src {
                return quote_namespace_if_needed(destination);
            }
        }
        format!(
            "{} or {}",
            quote_namespace_if_needed(source),
            quote_namespace_if_needed(destination)
        )
    }

    fn is_namespace_not_found_error(
        database: &Namespace,
        error_type: &str,
        error_message: Option<&str>,
    ) -> bool {
        let error_type = error_type.trim();
        if error_type.eq_ignore_ascii_case("NoSuchNamespaceException") {
            true
        } else if error_type.eq_ignore_ascii_case("EntityNotFoundException") {
            error_message.is_some_and(|message| {
                let message = message.trim().trim_end_matches('.');
                let Some((entity, detail)) = message.split_once(' ') else {
                    return false;
                };
                let ns = Vec::<String>::from(database.clone()).join(".");
                (entity.eq_ignore_ascii_case("database")
                    || entity.eq_ignore_ascii_case("namespace"))
                    && (detail.eq_ignore_ascii_case("not found")
                        || detail.eq_ignore_ascii_case(&format!("{ns} not found")))
            })
        } else {
            false
        }
    }

    fn is_table_already_exists_error_type(error_type: &str) -> bool {
        let error_type = error_type.trim();
        error_type.eq_ignore_ascii_case("AlreadyExistsException")
            || error_type.eq_ignore_ascii_case("TableAlreadyExistsException")
            || error_type.eq_ignore_ascii_case("TableAlreadyExists")
            || error_type.eq_ignore_ascii_case("TabularAlreadyExists")
    }

    fn is_view_already_exists_error_type(error_type: &str) -> bool {
        let error_type = error_type.trim();
        Self::is_table_already_exists_error_type(error_type)
            || error_type.eq_ignore_ascii_case("ViewAlreadyExistsException")
            || error_type.eq_ignore_ascii_case("ViewAlreadyExists")
    }

    async fn table_exists(
        &self,
        catalog_config: &CatalogConfig<'_>,
        database: &Namespace,
        table: &str,
    ) -> bool {
        let Ok(namespace) = catalog_config.namespace_string(database) else {
            return false;
        };
        let prefix = catalog_config.prefix().map(ToOwned::to_owned);
        let table_name = table.to_string();
        matches!(
            self.with_auth_retry(|client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                let table_name = table_name.clone();
                async move { client.table_exists(prefix, namespace, table_name).await }
            })
            .await,
            Ok(Ok(_))
        )
    }

    async fn is_table_already_exists_conflict<E>(
        &self,
        catalog_config: &CatalogConfig<'_>,
        database: &Namespace,
        table: &str,
        error: &ApiError<E>,
    ) -> bool {
        if error.status() != Some(reqwest::StatusCode::CONFLICT) {
            return false;
        }
        if let Some(error_type) = error.error_type().map(str::trim).filter(|t| !t.is_empty()) {
            if Self::is_table_already_exists_error_type(error_type) {
                return true;
            }
            if !error_type.eq_ignore_ascii_case("Conflict")
                && !error_type.eq_ignore_ascii_case("ConflictException")
            {
                return false;
            }
        }
        self.table_exists(catalog_config, database, table).await
    }

    fn format_http_error(
        status: reqwest::StatusCode,
        suppress_details: bool,
        error_type: Option<&str>,
        message: Option<&str>,
    ) -> String {
        if status.is_success() {
            return format!("HTTP {status}: invalid response body");
        }
        if suppress_details {
            return format!("HTTP {status}");
        }
        let error_type = error_type.map(str::trim).unwrap_or("");
        let message = message.map(str::trim).unwrap_or("");
        match (error_type.is_empty(), message.is_empty()) {
            (true, true) => format!("HTTP {status}"),
            (false, true) => format!("HTTP {status}: {error_type}"),
            (true, false) => format!("HTTP {status}: {message}"),
            (false, false) => format!("HTTP {status}: {error_type}: {message}"),
        }
    }

    /// Formats an API error from a credential-returning endpoint without leaking raw response
    /// bodies or `serde_json` parse values that may contain vended secrets.
    ///
    /// Uses the scrubbed structured `error_type` and `message` extracted by `sail_catalog::openapi`
    /// across all Iceberg operations while keeping SigV4 responses strictly redacted to status code.
    fn sanitized_api_error<E>(&self, error: &ApiError<E>) -> String {
        match error {
            ApiError::Sign(error) => format!("request signing error: {error}"),
            ApiError::Request(error) => format!("request error: {error}"),
            ApiError::Response(response) => Self::format_http_error(
                response.status,
                self.options.sigv4.is_some() || response.suppress_details,
                response.error_type.as_deref(),
                response.message.as_deref(),
            ),
            ApiError::Unknown(response) => Self::format_http_error(
                response.status,
                self.options.sigv4.is_some() || response.suppress_details,
                response.error_type.as_deref(),
                response.message.as_deref(),
            ),
        }
    }

    fn normalize_scan_planning_mode(value: &str) -> CatalogResult<String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "client" => Ok("client".to_string()),
            "server" => Ok("server".to_string()),
            other => Err(CatalogError::InvalidArgument(format!(
                "Invalid Iceberg REST {REST_TABLE_SCAN_PLANNING_MODE_KEY}: {other}"
            ))),
        }
    }

    /// Returns the scan planning mode from the table or catalog config, without validating it.
    fn configured_scan_planning_mode(
        table_config: Option<&HashMap<String, String>>,
        catalog_config: &CatalogConfig<'_>,
    ) -> Option<String> {
        table_config
            .and_then(|config| config.get(REST_TABLE_SCAN_PLANNING_MODE_KEY))
            .or_else(|| {
                catalog_config
                    .properties
                    .get(REST_TABLE_SCAN_PLANNING_MODE_KEY)
            })
            .map(|value| value.trim().to_ascii_lowercase())
    }

    fn effective_scan_planning_mode(
        table_config: Option<&HashMap<String, String>>,
        catalog_config: &CatalogConfig<'_>,
    ) -> CatalogResult<Option<String>> {
        Self::configured_scan_planning_mode(table_config, catalog_config)
            .map(|value| Self::normalize_scan_planning_mode(&value))
            .transpose()
    }

    fn remote_signing_enabled(
        table_config: Option<&HashMap<String, String>>,
        catalog_config: &CatalogConfig<'_>,
    ) -> bool {
        credentials_remote_signing_enabled(
            None,
            table_config,
            catalog_config.properties.as_ref(),
            None,
        )
    }

    fn hash_non_secret_string_map<'a>(
        entries: impl IntoIterator<Item = (&'a String, &'a String)>,
        hasher: &mut impl Hasher,
    ) {
        let mut entries = entries.into_iter().collect::<Vec<_>>();
        entries.sort_by_key(|(key, _)| *key);
        for (key, value) in entries {
            key.hash(hasher);
            if !is_secret_config_key(key) {
                value.hash(hasher);
            }
        }
    }

    fn rest_table_session_fingerprint(
        catalog: &str,
        database: &Namespace,
        table: &str,
        scan_planning_mode: Option<&str>,
        remote_signing_enabled: bool,
        result: &crate::r#gen::LoadTableResult,
    ) -> String {
        let mut hasher = DefaultHasher::new();
        catalog.hash(&mut hasher);
        let namespace: Vec<String> = database.clone().into();
        namespace.hash(&mut hasher);
        table.hash(&mut hasher);
        result.metadata_location.hash(&mut hasher);
        result.metadata.table_uuid.hash(&mut hasher);
        scan_planning_mode.hash(&mut hasher);
        remote_signing_enabled.hash(&mut hasher);
        if let Some(config) = result.config.as_ref() {
            Self::hash_non_secret_string_map(config.iter(), &mut hasher);
        }
        if let Some(credentials) = result.storage_credentials.as_ref() {
            let mut summaries = credentials
                .iter()
                .map(|credential| {
                    let mut credential_hasher = DefaultHasher::new();
                    credential.prefix.hash(&mut credential_hasher);
                    Self::hash_non_secret_string_map(
                        credential.config.iter(),
                        &mut credential_hasher,
                    );
                    (credential.prefix.as_str(), credential_hasher.finish())
                })
                .collect::<Vec<_>>();
            summaries.sort_by_key(|(prefix, _)| *prefix);
            summaries.hash(&mut hasher);
        }
        format!("iceberg-rest:{:016x}", hasher.finish())
    }

    fn rest_table_session_ref(
        catalog: &str,
        database: &Namespace,
        table: &str,
        catalog_config: &CatalogConfig<'_>,
        result: &crate::r#gen::LoadTableResult,
    ) -> IcebergRestTableSessionRef {
        let config = result.config.as_ref();
        let credentials = result.storage_credentials.as_deref();
        // The mode is validated when table access begins, so that a table lookup
        // does not fail on it.
        let scan_planning_mode = Self::configured_scan_planning_mode(config, catalog_config);
        let remote_signing_enabled = Self::remote_signing_enabled(config, catalog_config);
        let fingerprint = Self::rest_table_session_fingerprint(
            catalog,
            database,
            table,
            scan_planning_mode.as_deref(),
            remote_signing_enabled,
            result,
        );
        IcebergRestTableSessionRef {
            fingerprint,
            scan_planning_mode,
            storage_credential_count: credentials
                .map(|credentials| credentials.len())
                .unwrap_or(0),
            remote_signing_enabled,
        }
    }

    fn collect_additional_table_locations(result: &crate::r#gen::LoadTableResult) -> Vec<String> {
        let mut locations = Vec::new();
        if let Some(properties) = result.metadata.properties.as_ref() {
            for key in [
                "write.data.path",
                "write.folder-storage.path",
                "write.metadata.path",
            ] {
                if let Some(value) = properties
                    .get(key)
                    .map(|v| v.trim())
                    .filter(|v| !v.is_empty())
                {
                    locations.push(value.to_string());
                }
            }
        }
        if let Some(metadata_location) = result
            .metadata_location
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            && let Some(parent) = parent_directory_location(metadata_location)
        {
            locations.push(parent);
        }
        locations
    }

    /// The credentials endpoint returns the complete set of scoped grants. Initial
    /// installs need every prefix, while a refresh selects just the requested route.
    async fn load_credential_entries(
        &self,
        catalog_config: &CatalogConfig<'_>,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<Vec<crate::r#gen::StorageCredential>> {
        if self.load_credentials_unsupported.load(Ordering::Relaxed)
            || catalog_config.supports_load_credentials() == Some(false)
        {
            return Ok(Vec::new());
        }
        let prefix = catalog_config.prefix().map(ToOwned::to_owned);
        let namespace = catalog_config.namespace_string(database)?;
        let table_name = table.to_string();
        let response = self
            .with_auth_retry(|client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                let table_name = table_name.clone();
                async move { client.load_credentials(prefix, namespace, table_name).await }
            })
            .await?;
        match response {
            Ok(response) => Ok(response.inner.storage_credentials),
            Err(error) => {
                if error.status() == Some(reqwest::StatusCode::NOT_FOUND)
                    && let Some(error_type) = error.error_type()
                    && let Some(not_found) =
                        Self::map_not_found_error(database, table, error_type, error.message())
                {
                    return Err(not_found);
                }
                let unsupported = match error.status() {
                    Some(
                        reqwest::StatusCode::METHOD_NOT_ALLOWED
                        | reqwest::StatusCode::NOT_ACCEPTABLE
                        | reqwest::StatusCode::NOT_IMPLEMENTED,
                    ) => true,
                    Some(reqwest::StatusCode::NOT_FOUND) => {
                        catalog_config.supports_load_credentials() != Some(true)
                    }
                    _ => false,
                };
                if !unsupported {
                    let message = format!(
                        "Failed to load storage credentials for table {}.{}: {}",
                        quote_namespace_if_needed(database),
                        quote_name_if_needed(table),
                        self.sanitized_api_error(&error)
                    );
                    return Err(Self::map_http_status_error(error.status(), message));
                }
                self.load_credentials_unsupported
                    .store(true, Ordering::Relaxed);
                Ok(Vec::new())
            }
        }
    }

    // As with on-demand refresh, a catalog may decline to vend credentials for
    // an otherwise writable table. Never hide a missing table or an invalid grant.
    fn optional_credential_response<T>(response: CatalogResult<T>) -> CatalogResult<Option<T>> {
        match response {
            Ok(value) => Ok(Some(value)),
            Err(
                CatalogError::Unauthorized(_)
                | CatalogError::Forbidden(_)
                | CatalogError::CredentialUnavailable(_)
                | CatalogError::External(_),
            ) => {
                log::warn!("Optional Iceberg credential request failed after table creation");
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    async fn load_created_table_credentials(
        &self,
        config: &CatalogConfig<'_>,
        database: &Namespace,
        table: &str,
        result: &mut crate::r#gen::LoadTableResult,
    ) -> CatalogResult<TableStorageCredentialsUpdate> {
        let entries = Self::optional_credential_response(
            self.load_credential_entries(config, database, table).await,
        )?
        .unwrap_or_default();
        if !entries.is_empty() {
            let decision = select_refreshed_storage_credential(
                result.metadata.location.as_deref().unwrap_or_default(),
                config.properties.as_ref(),
                None,
                &entries,
                result.config.as_ref(),
            )?;
            result.storage_credentials = Some(entries);
            if !matches!(decision, RefreshedStorageCredential::NotFound) {
                return self.extract_initial_credentials(config, result);
            }
        }

        // Some catalogs vend only on a delegated loadTable, even when the
        // credentials endpoint returns grants for separate data directories.
        let Some(mut fresh) = Self::optional_credential_response(
            self.load_table_result(database, table, config.access_delegation())
                .await,
        )?
        else {
            return self.extract_initial_credentials(config, result);
        };
        if fresh.metadata.table_uuid != result.metadata.table_uuid
            || fresh.metadata.location != result.metadata.location
        {
            return Err(CatalogError::StaleMetadata(
                "Created Iceberg table changed while loading storage credentials".into(),
            ));
        }
        if let Some(entries) = result.storage_credentials.take().filter(|v| !v.is_empty()) {
            // If loadTable vends via legacy config, keep its original table-owned
            // scopes. Rank these with the fetched grants so a more specific prefix
            // can still override the root or require remote signing.
            if fresh.storage_credentials.as_ref().is_none_or(Vec::is_empty)
                && let Some(legacy) = fresh.config.as_ref()
                && let TableStorageCredentialsUpdate::Provided(routes) =
                    self.extract_initial_credentials(config, &fresh)?
            {
                fresh.storage_credentials = Some(
                    routes
                        .into_iter()
                        .map(|route| crate::r#gen::StorageCredential {
                            prefix: route.location,
                            config: legacy.clone(),
                        })
                        .collect(),
                );
            }
            fresh
                .storage_credentials
                .get_or_insert_default()
                .extend(entries);
        }
        self.extract_initial_credentials(config, &fresh)
    }

    fn extract_initial_credentials(
        &self,
        catalog_config: &CatalogConfig<'_>,
        result: &crate::r#gen::LoadTableResult,
    ) -> CatalogResult<TableStorageCredentialsUpdate> {
        let Some(table_location) = result.metadata.location.as_deref() else {
            return Ok(TableStorageCredentialsUpdate::NoneIssued);
        };
        let additional_locations = Self::collect_additional_table_locations(result);
        if !self.options.vended_credentials {
            let routes = (!ambient_s3_endpoint_configured()).then(|| {
                extract_table_s3_environment_routes(
                    table_location,
                    &additional_locations,
                    catalog_config.properties.as_ref(),
                    result.config.as_ref(),
                )
            });
            return Ok(TableStorageCredentialsUpdate::from_authoritative(routes));
        }
        let credentials = extract_table_storage_credentials_with_locations(
            table_location,
            &additional_locations,
            catalog_config.properties.as_ref(),
            result.config.as_ref(),
            result.storage_credentials.as_deref(),
        )?;
        if !credentials.is_empty() {
            return Ok(TableStorageCredentialsUpdate::Provided(credentials));
        }
        let any_remote_signing =
            Self::remote_signing_enabled(result.config.as_ref(), catalog_config)
                || result
                    .storage_credentials
                    .as_deref()
                    .is_some_and(|entries| {
                        entries.iter().any(|entry| {
                            credentials_remote_signing_enabled(
                                Some(&entry.config),
                                result.config.as_ref(),
                                catalog_config.properties.as_ref(),
                                None,
                            )
                        })
                    });
        if !any_remote_signing && !ambient_s3_endpoint_configured() {
            let routes = extract_table_s3_environment_routes(
                table_location,
                &additional_locations,
                catalog_config.properties.as_ref(),
                result.config.as_ref(),
            );
            if !routes.is_empty() {
                return Ok(TableStorageCredentialsUpdate::Provided(routes));
            }
        }
        Ok(TableStorageCredentialsUpdate::NoneIssued)
    }

    fn validate_create_table_access_session_requirements(
        catalog: &str,
        database: &Namespace,
        table: &str,
        catalog_config: &CatalogConfig<'_>,
        result: &crate::r#gen::LoadTableResult,
    ) -> CatalogResult<()> {
        let scan_planning_mode =
            Self::effective_scan_planning_mode(result.config.as_ref(), catalog_config)?;
        if scan_planning_mode.as_deref() == Some("server") {
            return Err(CatalogError::UnsupportedCapability(
                "Iceberg REST access session requirements returned by create_table are not supported for create+write yet: server-side scan planning".to_string(),
            ));
        }

        if Self::remote_signing_enabled(result.config.as_ref(), catalog_config) {
            log::warn!(
                "Iceberg REST catalog {} create_table for {}.{} returned remote signing; using configured object-store credentials for create+write",
                catalog,
                quote_namespace_if_needed(database),
                quote_name_if_needed(table),
            );
        }

        Ok(())
    }

    fn validate_created_table(
        request: &crate::r#gen::CreateTableRequest,
        result: &crate::r#gen::LoadTableResult,
        minimum: FormatVersion,
        check_writer_schema: bool,
    ) -> CatalogResult<()> {
        let incompatible = |reason: String| {
            if request.stage_create == Some(true) {
                CatalogError::NotSupported(format!("Staged Iceberg REST table {reason}"))
            } else {
                CatalogError::UnsupportedCapability(format!(
                    "Created Iceberg REST table {reason}. The table may already exist. Check its metadata before retrying"
                ))
            }
        };
        if result.metadata.format_version < minimum as i32 {
            return Err(incompatible(format!(
                "has format-version {} but requires at least {}",
                result.metadata.format_version, minimum as i32
            )));
        }
        let expected = &request.schema;
        if !check_writer_schema
            && !expected
                .fields
                .iter()
                .any(|field| field.initial_default.is_some() || field.write_default.is_some())
        {
            return Ok(());
        }
        let schema = result
            .metadata
            .schemas
            .as_ref()
            .and_then(|schemas| match result.metadata.current_schema_id {
                Some(id) => schemas.iter().find(|schema| schema.schema_id == Some(id)),
                None => schemas.last(),
            })
            .ok_or_else(|| incompatible("has no current schema".to_string()))?;
        // Normalize collection element names and type spellings before comparison.
        let parse_schema =
            |schema: &crate::r#gen::Schema| -> CatalogResult<sail_iceberg::spec::Schema> {
                serde_json::to_value(schema)
                    .and_then(serde_json::from_value)
                    .map_err(|error| {
                        CatalogError::External(format!("Invalid Iceberg write schema: {error}"))
                    })
            };
        let actual = parse_schema(schema)?;
        let expected = parse_schema(expected)?;
        // Catalogs may reassign field IDs on create. Defaults belong to the named column.
        for field in expected.fields() {
            if (field.initial_default.is_some() || field.write_default.is_some())
                && !actual.field_by_name(&field.name).is_some_and(|candidate| {
                    candidate.initial_default == field.initial_default
                        && candidate.write_default == field.write_default
                })
            {
                return Err(incompatible(format!(
                    "did not preserve the defaults for column '{}'",
                    field.name
                )));
            }
        }
        // Non-staged CTAS writers are already bound to the requested field IDs.
        if check_writer_schema && actual.fields() != expected.fields() {
            return Err(CatalogError::UnsupportedCapability(
                "Iceberg REST catalog changed the schema or field IDs for create+write; create the table first and then insert into it".to_string(),
            ));
        }
        Ok(())
    }

    async fn register_metadata_file(
        &self,
        database: &Namespace,
        table: &str,
        metadata_file: &str,
    ) -> CatalogResult<crate::r#gen::LoadTableResult> {
        let config = self.resolved_catalog_config().await?;
        let prefix = config.prefix().map(ToOwned::to_owned);
        let namespace = config.namespace_string(database)?;
        let request = crate::r#gen::RegisterTableRequest {
            name: table.to_owned(),
            metadata_location: metadata_file.to_owned(),
            overwrite: Some(false),
        };
        let access_delegation = if self.options.vended_credentials {
            config.access_delegation().map(ToOwned::to_owned)
        } else {
            None
        };
        let response = self
            .with_auth_retry(|client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                let access_delegation = access_delegation.clone();
                let request = request.clone();
                async move {
                    client
                        .register_table(prefix, namespace, access_delegation, request)
                        .await
                }
            })
            .await?;
        match response {
            Ok(response) => {
                let result = response.inner;
                if self.options.vended_credentials {
                    if access_delegation.is_some() {
                        self.table_s3_defaults
                            .record(database, table, result.config.as_ref());
                    } else {
                        self.table_s3_defaults.remove_table(database, table);
                    }
                }
                Ok(result)
            }
            Err(error) => {
                if self
                    .is_table_already_exists_conflict(config, database, table, &error)
                    .await
                {
                    Err(CatalogError::AlreadyExists(
                        CatalogObject::Table,
                        table.to_owned(),
                    ))
                } else if error.status() == Some(reqwest::StatusCode::NOT_FOUND) {
                    Err(CatalogError::NotFound(
                        CatalogObject::Namespace,
                        quote_namespace_if_needed(database),
                    ))
                } else if Self::commit_state_is_unknown(&error) {
                    Err(CatalogError::CommitStateUnknown(
                        format!(
                            "Failed to confirm Iceberg table registration: {}",
                            self.sanitized_api_error(&error)
                        )
                        .into(),
                    ))
                } else {
                    Err(Self::map_http_status_error(
                        error.status(),
                        format!(
                            "Failed to register Iceberg table: {}",
                            self.sanitized_api_error(&error)
                        ),
                    ))
                }
            }
        }
    }

    /// Converts an Iceberg REST API table load result into a catalog `TableStatus`.
    fn load_table_result_to_status(
        catalog: &str,
        database: &Namespace,
        table: &str,
        result: crate::r#gen::LoadTableResult,
    ) -> CatalogResult<TableStatus> {
        log::trace!(
            "Iceberg REST table load result: catalog={}, database={:?}, table={}, metadata.location={:?}, metadata-location={:?}",
            catalog,
            database,
            table,
            result.metadata.location,
            result.metadata_location,
        );
        // Table-specific config and storage credentials are access-session state, not
        // display table properties.
        // TODO: Preserve unused fields in `TableMetadata` when Sail exposes them.
        let crate::r#gen::TableMetadata {
            format_version,
            table_uuid,
            location,
            last_updated_ms,
            next_row_id,
            properties,
            schemas,
            current_schema_id,
            last_column_id,
            partition_specs,
            default_spec_id,
            last_partition_id,
            sort_orders,
            default_sort_order_id,
            encryption_keys: _,
            snapshots: _,
            refs: _,
            current_snapshot_id,
            last_sequence_number,
            snapshot_log: _,
            metadata_log: _,
            statistics,
            partition_statistics,
        } = *result.metadata;

        let current_schema =
            find_by_id_or_last(schemas.as_ref(), current_schema_id, |s| s.schema_id);
        let default_partition_spec =
            find_by_id_or_last(partition_specs.as_ref(), default_spec_id, |s| s.spec_id);

        let partition_field_ids: std::collections::HashSet<i32> = default_partition_spec
            .map(|spec| {
                spec.fields
                    .iter()
                    .filter(|f| !f.transform.0.trim().eq_ignore_ascii_case("void"))
                    .map(|f| f.source_id)
                    .collect()
            })
            .unwrap_or_default();

        let bucket_field_ids: std::collections::HashSet<i32> = default_partition_spec
            .map(|spec| {
                spec.fields
                    .iter()
                    .filter(|f| f.transform.0.trim().to_lowercase().starts_with("bucket"))
                    .map(|f| f.source_id)
                    .collect()
            })
            .unwrap_or_default();

        let (columns, id_to_name) = if let Some(schema) = current_schema {
            let mut nested_fields = Vec::with_capacity(schema.fields.len());
            let mut cols = Vec::with_capacity(schema.fields.len());
            for field in &schema.fields {
                let iceberg_type =
                    sail_iceberg::spec::types::Type::try_from(field.r#type.as_ref().clone())?;
                let nested_field =
                    NestedField::new(field.id, field.name.clone(), iceberg_type, field.required);
                let arrow_field =
                    iceberg_field_to_arrow(&nested_field).map_err(CatalogError::DataFusionError)?;
                let data_type = arrow_field.data_type().clone();
                let field_id = field.id;
                nested_fields.push(Arc::new(nested_field));
                cols.push(TableColumnStatus {
                    metadata: arrow_field
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                    name: field.name.clone(),
                    data_type,
                    nullable: !field.required,
                    comment: field.doc.clone(),
                    default: None,
                    generated_always_as: None,
                    identity: None,
                    is_partition: partition_field_ids.contains(&field_id),
                    is_bucket: bucket_field_ids.contains(&field_id),
                    is_cluster: false,
                });
            }
            let struct_type = StructType::new(nested_fields);
            let (_, id_to_name) =
                sail_iceberg::spec::SchemaBuilder::build_name_indexes(&struct_type);
            (cols, id_to_name)
        } else {
            (Vec::new(), HashMap::new())
        };

        let partition_by = match (current_schema, default_partition_spec) {
            (Some(_), Some(spec)) => spec
                .fields
                .iter()
                .filter_map(|field| {
                    let transform: sail_iceberg::Transform =
                        match field.transform.0.trim().to_ascii_lowercase().parse() {
                            Ok(transform) => transform,
                            Err(e) => return Some(Err(CatalogError::External(e))),
                        };
                    if matches!(transform, sail_iceberg::Transform::Void) {
                        return None;
                    }
                    let source_column = match id_to_name.get(&field.source_id) {
                        Some(name) => name.clone(),
                        None => {
                            return Some(Err(CatalogError::External(format!(
                                "Partition field source id {} not found in schema",
                                field.source_id
                            ))));
                        }
                    };
                    Some(
                        catalog_partition_field_from_iceberg(source_column, transform)
                            .map_err(CatalogError::External),
                    )
                })
                .collect::<CatalogResult<Vec<_>>>()?,
            _ => Vec::new(),
        };

        let default_sort_order =
            find_by_id_or_last(sort_orders.as_ref(), default_sort_order_id, |o| {
                Some(o.order_id)
            });

        // `CatalogTableSort` represents flat top-level column names consumed by write
        // planning (`create_sort_order`); nested struct paths would fail schema lookup or
        // collide with dotted top-level columns. Keep only the leading top-level prefix
        // (skipping void transforms); full Iceberg sort orders are still read directly from
        // table metadata by `IcebergLakeSource`.
        let sort_by: Vec<CatalogTableSort> = match (current_schema, default_sort_order) {
            (Some(schema), Some(order)) => order
                .fields
                .iter()
                .filter(|sort_field| !sort_field.transform.0.trim().eq_ignore_ascii_case("void"))
                .map_while(|sort_field| {
                    schema
                        .fields
                        .iter()
                        .find(|f| f.id == sort_field.source_id)
                        .map(|field| {
                            let ascending = match *sort_field.direction {
                                crate::r#gen::SortDirection::Asc => true,
                                crate::r#gen::SortDirection::Desc => false,
                            };
                            CatalogTableSort {
                                column: field.name.clone(),
                                ascending,
                            }
                        })
                })
                .collect(),
            _ => Vec::new(),
        };

        // `CatalogTableConstraint::PrimaryKey` maps to top-level Arrow schema indices in
        // DataFusion (`Constraint::PrimaryKey(Vec<usize>)`). Only emit it when every
        // identifier field resolves to a top-level column so nested fields neither break
        // planning nor truncate a composite key into a false subset key.
        let constraints = current_schema
            .and_then(|schema| {
                schema.identifier_field_ids.as_ref().and_then(|ids| {
                    if ids.is_empty() {
                        None
                    } else {
                        let pk_columns = ids
                            .iter()
                            .map(|id| {
                                schema
                                    .fields
                                    .iter()
                                    .find(|f| f.id == *id)
                                    .map(|f| f.name.clone())
                            })
                            .collect::<Option<Vec<_>>>()?;
                        Some(vec![CatalogTableConstraint::PrimaryKey {
                            name: None,
                            columns: pk_columns,
                        }])
                    }
                })
            })
            .unwrap_or_default();

        let mut properties: HashMap<String, String> = properties.unwrap_or_default();

        let comment = get_property(&properties, "comment");

        if let Some(metadata_location) = result.metadata_location {
            properties.insert(METADATA_LOCATION_KEY.to_string(), metadata_location);
        }
        properties.insert(
            "metadata.format-version".to_string(),
            format_version.to_string(),
        );
        properties.insert("metadata.table-uuid".to_string(), table_uuid);

        if let Some(v) = last_updated_ms {
            properties.insert("metadata.last-updated-ms".to_string(), v.to_string());
        }
        if let Some(v) = next_row_id {
            properties.insert("metadata.next-row-id".to_string(), v.to_string());
        }
        if let Some(v) = current_schema_id {
            properties.insert("metadata.current-schema-id".to_string(), v.to_string());
        }
        if let Some(v) = last_column_id {
            properties.insert("metadata.last-column-id".to_string(), v.to_string());
        }
        if let Some(v) = default_spec_id {
            properties.insert("metadata.default-spec-id".to_string(), v.to_string());
        }
        if let Some(v) = last_partition_id {
            properties.insert("metadata.last-partition-id".to_string(), v.to_string());
        }
        if let Some(v) = default_sort_order_id {
            properties.insert("metadata.default-sort-order-id".to_string(), v.to_string());
        }
        if let Some(v) = current_snapshot_id {
            properties.insert("metadata.current-snapshot-id".to_string(), v.to_string());
        }
        if let Some(v) = last_sequence_number {
            properties.insert("metadata.last-sequence-number".to_string(), v.to_string());
        }
        if let Some(v) = statistics {
            properties.insert(
                "metadata.statistics".to_string(),
                serde_json::to_string(&v).unwrap_or_default(),
            );
        }
        if let Some(v) = partition_statistics {
            properties.insert(
                "metadata.partition-statistics".to_string(),
                serde_json::to_string(&v).unwrap_or_default(),
            );
        }

        let properties: Vec<_> = properties.into_iter().collect();

        Ok(TableStatus {
            catalog: Some(catalog.to_string()),
            database: database.clone().into(),
            name: table.to_string(),
            kind: TableKind::Table {
                columns,
                comment,
                constraints,
                location,
                format: "iceberg".to_string(),
                partition_by,
                sort_by,
                bucket_by: None,
                properties,
                is_external: true,
            },
            catalog_metadata: vec![],
        })
    }

    async fn load_view_result(
        &self,
        database: &Namespace,
        view: &str,
    ) -> CatalogResult<crate::r#gen::LoadViewResult> {
        let catalog_config = self.resolved_catalog_config().await?;
        let prefix = catalog_config.prefix().map(ToOwned::to_owned);
        let namespace = catalog_config.namespace_string(database)?;
        let view_name = view.to_string();
        self.with_auth_retry(|client| {
            let prefix = prefix.clone();
            let namespace = namespace.clone();
            let view_name = view_name.clone();
            async move { client.load_view(prefix, namespace, view_name).await }
        })
        .await?
        .map(|response| response.inner)
        .map_err(|e| match e.status().map(|status| status.as_u16()) {
            Some(405 | 406 | 501) => CatalogError::NotSupported("get view".to_string()),
            Some(404) => {
                if e.error_type()
                    .is_some_and(|t| t.trim() == "NoSuchNamespaceException")
                {
                    CatalogError::NotFound(
                        CatalogObject::Namespace,
                        quote_namespace_if_needed(database),
                    )
                } else {
                    CatalogError::NotFound(
                        CatalogObject::View,
                        format!(
                            "{}.{}",
                            quote_namespace_if_needed(database),
                            quote_name_if_needed(view)
                        ),
                    )
                }
            }
            Some(401) => CatalogError::Unauthorized(format!("Failed to load view: {e}")),
            Some(403) => CatalogError::Forbidden(format!("Failed to load view: {e}")),
            Some(419) => CatalogError::AuthExpired(format!("Failed to load view: {e}")),
            Some(429) => CatalogError::RateLimited(format!("Failed to load view: {e}")),
            _ => CatalogError::External(format!(
                "Failed to load view {}.{}: {e}",
                quote_namespace_if_needed(database),
                quote_name_if_needed(view)
            )),
        })
    }

    async fn replace_view(
        &self,
        database: &Namespace,
        view: &str,
        metadata: &crate::r#gen::ViewMetadata,
        request: crate::r#gen::CreateViewRequest,
    ) -> CatalogResult<TableStatus> {
        let request = replace_view_request(metadata, request)?;
        let catalog_config = self.resolved_catalog_config().await?;
        let prefix = catalog_config.prefix().map(ToOwned::to_owned);
        let namespace = catalog_config.namespace_string(database)?;
        let view_name = view.to_string();
        let unknown = |error: String| {
            CatalogError::CommitStateUnknown(
                format!(
                    "Iceberg REST view replacement for {}.{} may have succeeded: {error}. Check the view state before retrying",
                    quote_namespace_if_needed(database),
                    quote_name_if_needed(view)
                )
                .into(),
            )
        };
        let response = self
            .with_auth_retry(|client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                let view_name = view_name.clone();
                let request = request.clone();
                async move {
                    client
                        .replace_view(prefix, namespace, view_name, request)
                        .await
                }
            })
            .await?
            .map_err(|error| {
                if Self::commit_state_is_unknown(&error) {
                    return unknown(error.to_string());
                }
                let message = format!("Failed to replace view: {error}");
                match error.status().map(|status| status.as_u16()) {
                    Some(404) => CatalogError::NotFound(
                        CatalogObject::View,
                        format!(
                            "{}.{}",
                            quote_namespace_if_needed(database),
                            quote_name_if_needed(view)
                        ),
                    ),
                    Some(409) => CatalogError::Conflict(message),
                    Some(400) => CatalogError::CommitRejected(message),
                    Some(401) => CatalogError::Unauthorized(message),
                    Some(403) => CatalogError::Forbidden(message),
                    Some(405 | 406 | 501) => CatalogError::NotSupported(message),
                    Some(429) => CatalogError::RateLimited(message),
                    _ => CatalogError::External(message),
                }
            })?;
        // A successful commit can still return metadata that we cannot interpret.
        // Do not report that as a definite failure or retry the mutation.
        validate_view_metadata(&response.inner.metadata)
            .and_then(|()| {
                Self::load_view_result_to_status(&self.name, database, view, response.inner)
            })
            .map_err(|error| unknown(error.to_string()))
    }

    fn load_view_result_to_status(
        catalog: &str,
        database: &Namespace,
        view: &str,
        result: crate::r#gen::LoadViewResult,
    ) -> CatalogResult<TableStatus> {
        // TODO: Do we want to do anything with:
        //  - `result.config``
        //  - Unused fields in `ViewMetadata`?
        let crate::r#gen::ViewMetadata {
            view_uuid,
            format_version,
            location,
            current_version_id,
            versions,
            version_log: _,
            schemas,
            properties,
        } = *result.metadata;

        let current_version = versions.iter().find(|v| v.version_id == current_version_id);

        let current_schema = if let Some(version) = current_version {
            schemas
                .iter()
                .find(|s| s.schema_id == Some(version.schema_id))
        } else {
            schemas.last()
        };

        let columns = if let Some(schema) = current_schema {
            let mut cols = Vec::new();
            for field in &schema.fields {
                let iceberg_type =
                    sail_iceberg::spec::types::Type::try_from(field.r#type.as_ref().clone())?;
                let arrow_field = iceberg_field_to_arrow(&NestedField::new(
                    field.id,
                    field.name.clone(),
                    iceberg_type,
                    field.required,
                ))
                .map_err(CatalogError::DataFusionError)?;
                let data_type = arrow_field.data_type().clone();
                cols.push(TableColumnStatus {
                    metadata: arrow_field
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                    name: field.name.clone(),
                    data_type,
                    nullable: !field.required,
                    comment: field.doc.clone(),
                    default: None,
                    generated_always_as: None,
                    identity: None,
                    is_partition: false,
                    is_bucket: false,
                    is_cluster: false,
                });
            }
            cols
        } else {
            Vec::new()
        };

        let definition = current_version
            .and_then(|v| {
                v.representations
                    .iter()
                    .find(|r| match r {
                        crate::r#gen::ViewRepresentation::SqlViewRepresentation(r) => {
                            r.dialect.trim().to_lowercase() == "spark"
                        }
                    })
                    .or_else(|| v.representations.last())
            })
            .map(|r| match r {
                crate::r#gen::ViewRepresentation::SqlViewRepresentation(r) => r.sql.clone(),
            })
            .unwrap_or_default();

        let mut properties: HashMap<String, String> = properties.unwrap_or_default();

        let comment = get_property(&properties, "comment");

        properties.insert(METADATA_LOCATION_KEY.to_string(), result.metadata_location);
        properties.insert("metadata.view-uuid".to_string(), view_uuid);
        properties.insert(
            "metadata.format-version".to_string(),
            format_version.to_string(),
        );
        properties.insert("metadata.location".to_string(), location);
        properties.insert(
            "metadata.current-version-id".to_string(),
            current_version_id.to_string(),
        );

        let properties: Vec<_> = properties.into_iter().collect();

        Ok(TableStatus {
            catalog: Some(catalog.to_string()),
            database: database.clone().into(),
            name: view.to_string(),
            kind: TableKind::View {
                resolution_context: current_version.map(|version| {
                    ViewResolutionContext::new(
                        version
                            .default_catalog
                            .clone()
                            .unwrap_or_else(|| catalog.to_owned()),
                        version.default_namespace.0.clone(),
                    )
                }),
                definition,
                columns,
                comment,
                properties,
            },
            catalog_metadata: vec![],
        })
    }
}

#[async_trait::async_trait]
impl CatalogProvider for IcebergRestCatalogProvider {
    fn get_name(&self) -> &str {
        &self.name
    }

    fn vended_credentials_enabled(&self) -> bool {
        self.options.vended_credentials
    }

    fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
        let mut capabilities = vec![
            LakehouseCapability::TableAccessSessions,
            LakehouseCapability::CredentialVending,
            LakehouseCapability::IcebergRestCommit,
        ];
        if !self.stage_create_unsupported.load(Ordering::Relaxed) {
            capabilities.push(LakehouseCapability::CatalogManagedCreate);
        }
        capabilities
    }

    async fn plan_lakehouse_create(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan> {
        let _ = (database, table);
        let requirement = self.create_table_metadata_requirement(&request.options)?;
        let mut plan = plan_lakehouse_create_from_requirement(
            self.get_name(),
            request.catalog_table,
            &request.options,
            requirement,
            &self.lakehouse_capabilities(),
        );
        if !ambient_s3_endpoint_configured()
            && let Some(location) = plan.table.status.location.as_deref()
        {
            let catalog_config = self.resolved_catalog_config().await?;
            let routes = extract_table_s3_environment_routes(
                location,
                &[],
                catalog_config.properties.as_ref(),
                None,
            );
            if !routes.is_empty() {
                plan.table.initial_credentials = TableStorageCredentialsUpdate::Provided(routes);
            }
        }
        Ok(plan)
    }

    async fn get_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: sail_catalog::lakehouse::ResolveLakehouseTableRequest,
    ) -> CatalogResult<(TableStatus, sail_catalog::lakehouse::LakehouseResolvedTable)> {
        let config = self.resolved_catalog_config().await?;
        let access_delegation = config.access_delegation();
        let (result, session, initial_credentials) = match self
            .load_table_result(database, table, access_delegation)
            .await
        {
            Ok(result) => {
                let session =
                    Self::rest_table_session_ref(&self.name, database, table, config, &result);
                let initial_credentials = self.extract_initial_credentials(config, &result)?;
                (result, Some(session), initial_credentials)
            }
            Err(error @ CatalogError::NotFound(_, _)) => return Err(error),
            // A server may reject the access delegation header before it looks up the table,
            // so the table is loaded again without the header. A view or a missing table is
            // then reported as not found. For an existing table, the session is left out, so
            // that table access loads the table again with the header.
            Err(error) if access_delegation.is_some() => {
                match self.load_table_result(database, table, None).await {
                    Ok(result) => (result, None, TableStorageCredentialsUpdate::NotLoaded),
                    Err(not_found @ CatalogError::NotFound(_, _)) => return Err(not_found),
                    Err(_) => return Err(error),
                }
            }
            Err(error) => return Err(error),
        };
        let status = Self::load_table_result_to_status(&self.name, database, table, result)?;
        let mut resolved = sail_catalog::lakehouse::resolve_lakehouse_table_status(
            &self.name,
            request.catalog_table,
            &status,
            request.operation,
            &self.lakehouse_capabilities(),
        );
        resolved.execution.rest_session = session;
        resolved.initial_credentials = initial_credentials;
        Ok((status, resolved))
    }

    fn create_table_metadata_requirement(
        &self,
        options: &CreateTableOptions,
    ) -> CatalogResult<sail_catalog::provider::CreateTableMetadataRequirement> {
        use sail_catalog::provider::{
            CreateTableMetadataRequirement, LakeSourceCreateMetadataMode,
        };
        if !options.format.eq_ignore_ascii_case("iceberg") {
            return Err(CatalogError::NotSupported(format!(
                "Iceberg REST catalog cannot create '{}' tables",
                options.format
            )));
        }
        if options.columns.is_empty()
            && options.location.is_some()
            && !options.is_write_precondition
        {
            Ok(CreateTableMetadataRequirement::LakeSource {
                mode: LakeSourceCreateMetadataMode::CatalogCoordinated,
            })
        } else {
            Ok(CreateTableMetadataRequirement::None)
        }
    }

    async fn create_database(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        let catalog_config = self.resolved_catalog_config().await?;

        let CreateDatabaseOptions {
            if_not_exists,
            comment,
            location,
            properties,
        } = options;

        let mut props = namespace_properties(properties);
        if let Some(c) = comment {
            props.insert("comment".to_string(), c);
        }
        if let Some(l) = location {
            props.insert("location".to_string(), l);
        }

        let request = crate::r#gen::CreateNamespaceRequest {
            namespace: Box::new(database.clone().into()),
            properties: if props.is_empty() { None } else { Some(props) },
        };
        let prefix = catalog_config.prefix().map(ToOwned::to_owned);

        let result = self
            .with_auth_retry(|client| {
                let prefix = prefix.clone();
                let request = request.clone();
                async move { client.create_namespace(prefix, request).await }
            })
            .await?
            .map(|response| response.inner);

        match result {
            Ok(result) => {
                let comment = result
                    .properties
                    .as_ref()
                    .and_then(|p| namespace_property(p, "comment"));
                let location = result
                    .properties
                    .as_ref()
                    .and_then(|p| namespace_property(p, "location"));
                let properties: Vec<_> =
                    result.properties.unwrap_or_default().into_iter().collect();

                Ok(DatabaseStatus {
                    catalog: self.name.clone(),
                    database: (*result.namespace).into(),
                    comment,
                    location,
                    properties,
                })
            }
            Err(e) if e.status() == Some(reqwest::StatusCode::CONFLICT) && if_not_exists => {
                match self.get_database(database).await {
                    Ok(status) => Ok(status),
                    Err(CatalogError::NotFound(CatalogObject::Namespace, _)) => Err(
                        CatalogError::External(format!("Failed to create namespace: {e}")),
                    ),
                    Err(err) => Err(err),
                }
            }
            Err(e) if e.status() == Some(reqwest::StatusCode::CONFLICT) => {
                Err(CatalogError::AlreadyExists(
                    CatalogObject::Namespace,
                    quote_namespace_if_needed(database),
                ))
            }
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                Err(CatalogError::NotFound(
                    CatalogObject::Namespace,
                    quote_namespace_if_needed(database),
                ))
            }
            Err(e) => Err(Self::map_http_status_error(
                e.status(),
                format!("Failed to create namespace: {e}"),
            )),
        }
    }

    async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
        let catalog_config = self.resolved_catalog_config().await?;
        let namespace = catalog_config.namespace_string(database)?;
        let prefix = catalog_config.prefix().map(ToOwned::to_owned);

        let result = self
            .with_auth_retry(|client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                async move { client.load_namespace_metadata(prefix, namespace).await }
            })
            .await?
            .map(|response| response.inner)
            .map_err(|e| match e {
                e if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => CatalogError::NotFound(
                    CatalogObject::Namespace,
                    quote_namespace_if_needed(database),
                ),
                e => Self::map_http_status_error(
                    e.status(),
                    format!(
                        "Failed to load namespace {}: {e}",
                        quote_namespace_if_needed(database)
                    ),
                ),
            })?;

        let comment = result
            .properties
            .as_ref()
            .and_then(|p| namespace_property(p, "comment"));
        let location = result
            .properties
            .as_ref()
            .and_then(|p| namespace_property(p, "location"));
        let properties: Vec<_> = result.properties.unwrap_or_default().into_iter().collect();

        Ok(DatabaseStatus {
            catalog: self.name.clone(),
            database: (*result.namespace).into(),
            comment,
            location,
            properties,
        })
    }

    async fn list_databases(
        &self,
        prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        let catalog_config = self.resolved_catalog_config().await?;
        let parent = prefix
            .map(|namespace| catalog_config.namespace_string(namespace))
            .transpose()?;

        let namespaces = self
            .list_all_namespaces(catalog_config, parent)
            .await?
            .map_err(|e| match prefix {
                Some(parent_ns) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                    CatalogError::NotFound(
                        CatalogObject::Namespace,
                        quote_namespace_if_needed(parent_ns),
                    )
                }
                _ => Self::map_http_status_error(
                    e.status(),
                    format!("Failed to list namespaces: {e}"),
                ),
            })?;

        Ok(namespaces
            .into_iter()
            .map(|namespace| DatabaseStatus {
                catalog: self.get_name().to_string(),
                database: namespace.into(),
                comment: None,
                location: None,
                properties: Vec::new(),
            })
            .collect())
    }

    async fn drop_database(
        &self,
        database: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        let catalog_config = self.resolved_catalog_config().await?;

        let DropDatabaseOptions { if_exists, cascade } = options;
        let prefix = catalog_config.prefix().map(ToOwned::to_owned);

        let drop_single_namespace = |target: &Namespace, allow_not_found: bool| {
            let prefix = prefix.clone();
            let target = target.clone();
            async move {
                let ns_string = catalog_config.namespace_string(&target)?;
                match self
                    .with_auth_retry(|client| {
                        let prefix = prefix.clone();
                        let ns_string = ns_string.clone();
                        async move { client.drop_namespace(prefix, ns_string).await }
                    })
                    .await?
                {
                    Ok(_) => {
                        self.table_s3_defaults.remove_namespace(&target);
                        Ok(())
                    }
                    Err(e)
                        if e.status() == Some(reqwest::StatusCode::NOT_FOUND)
                            && allow_not_found =>
                    {
                        self.table_s3_defaults.remove_namespace(&target);
                        Ok(())
                    }
                    Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                        Err(CatalogError::NotFound(
                            CatalogObject::Namespace,
                            quote_namespace_if_needed(&target),
                        ))
                    }
                    Err(e) if e.status() == Some(reqwest::StatusCode::CONFLICT) => {
                        Err(CatalogError::Conflict(format!(
                            "Namespace {} is not empty: {}",
                            quote_namespace_if_needed(&target),
                            self.sanitized_api_error(&e)
                        )))
                    }
                    Err(e) => Err(Self::map_http_status_error(
                        e.status(),
                        format!("Failed to drop namespace: {e}"),
                    )),
                }
            }
        };

        if !cascade {
            return drop_single_namespace(database, if_exists).await;
        }

        let mut namespaces = Vec::new();
        let mut visited = HashSet::from([Vec::<String>::from(database.clone())]);
        let mut stack = vec![database.clone()];
        while let Some(current) = stack.pop() {
            let current_parts = Vec::<String>::from(current.clone());
            let current_ns_string = catalog_config.namespace_string(&current)?;
            let children = match self
                .list_all_namespaces(catalog_config, Some(current_ns_string))
                .await?
            {
                Ok(namespaces) => namespaces,
                Err(e)
                    if matches!(
                        e.status(),
                        Some(
                            reqwest::StatusCode::NOT_FOUND
                                | reqwest::StatusCode::METHOD_NOT_ALLOWED
                                | reqwest::StatusCode::NOT_ACCEPTABLE
                                | reqwest::StatusCode::NOT_IMPLEMENTED
                        )
                    ) =>
                {
                    Vec::new()
                }
                Err(e) => {
                    return Err(Self::map_http_status_error(
                        e.status(),
                        format!(
                            "Failed to list child namespaces while cascading namespace drop: {e}"
                        ),
                    ));
                }
            };
            namespaces.push(current);
            for child in children {
                let child_parts: Vec<String> = child.into();
                // Guard against servers that ignore the `parent` query parameter.
                if child_parts.len() <= current_parts.len()
                    || child_parts[..current_parts.len()] != current_parts[..]
                {
                    continue;
                }
                if visited.insert(child_parts.clone())
                    && let Ok(child_ns) = Namespace::try_from(child_parts)
                {
                    stack.push(child_ns);
                }
            }
        }

        // Prefer purging tables when supported, but fall back to non-purge drops if the catalog
        // disables purge (for example Apache Polaris defaults `drop-with-purge.enabled` to false).
        let mut prefer_purge = catalog_config
            .properties
            .get("polaris.config.drop-with-purge.enabled")
            .map(|v| !v.trim().eq_ignore_ascii_case("false"))
            .unwrap_or(true);

        // A flattened listing can discover a grandchild before its parent.
        // Only depth guarantees that each namespace is empty when we drop it.
        namespaces.sort_by_key(|ns| Reverse(ns.tail.len()));
        for target in namespaces {
            let is_root = &target == database;
            let ns_string = catalog_config.namespace_string(&target)?;
            let mut namespace_missing = false;

            // For CASCADE, first drop all tables and views in the namespace before dropping it.
            // Each request re-reads the credential and retries once on a 401, so a token that
            // rotates partway through the cascade is recovered per request.
            match self
                .list_all_table_identifiers(catalog_config, ns_string.clone())
                .await?
            {
                Ok(identifiers) => {
                    for identifier in identifiers {
                        let initial_purge = prefer_purge;
                        let drop_result = self
                            .with_auth_retry(|client| {
                                let prefix = prefix.clone();
                                let ns_string = ns_string.clone();
                                let name = identifier.name.clone();
                                async move {
                                    client
                                        .drop_table(prefix, ns_string, name, Some(initial_purge))
                                        .await
                                }
                            })
                            .await?;

                        let final_result = match drop_result {
                            Err(e)
                                if initial_purge
                                    && matches!(
                                        e.status(),
                                        Some(
                                            reqwest::StatusCode::FORBIDDEN
                                                | reqwest::StatusCode::BAD_REQUEST
                                                | reqwest::StatusCode::METHOD_NOT_ALLOWED
                                                | reqwest::StatusCode::NOT_IMPLEMENTED
                                        )
                                    ) =>
                            {
                                let fallback = self
                                    .with_auth_retry(|client| {
                                        let prefix = prefix.clone();
                                        let ns_string = ns_string.clone();
                                        let name = identifier.name.clone();
                                        async move {
                                            client
                                                .drop_table(prefix, ns_string, name, Some(false))
                                                .await
                                        }
                                    })
                                    .await?;
                                if fallback.is_ok()
                                    || matches!(
                                        &fallback,
                                        Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND)
                                    )
                                {
                                    prefer_purge = false;
                                }
                                fallback
                            }
                            other => other,
                        };

                        match final_result {
                            Ok(_) => {
                                self.table_s3_defaults
                                    .remove_table(&target, &identifier.name);
                            }
                            // The table was already removed (a concurrent drop), which is
                            // an acceptable outcome for a cascade, so keep going.
                            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                                self.table_s3_defaults
                                    .remove_table(&target, &identifier.name);
                            }
                            Err(e) => {
                                return Err(Self::map_http_status_error(
                                    e.status(),
                                    format!(
                                        "Failed to drop table '{}' while cascading namespace drop: {e}",
                                        identifier.name
                                    ),
                                ));
                            }
                        }
                    }
                }
                // The namespace itself is already gone. Skip the optional views endpoint and
                // fall through to drop_single_namespace, which applies canonical if_exists handling.
                Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                    namespace_missing = true;
                }
                Err(e) => {
                    return Err(Self::map_http_status_error(
                        e.status(),
                        format!("Failed to list tables while cascading namespace drop: {e}"),
                    ));
                }
            }

            if !namespace_missing {
                match self
                    .list_all_view_identifiers(catalog_config, ns_string.clone())
                    .await?
                {
                    Ok(identifiers) => {
                        for identifier in identifiers {
                            match self
                                .with_auth_retry(|client| {
                                    let prefix = prefix.clone();
                                    let ns_string = ns_string.clone();
                                    let name = identifier.name.clone();
                                    async move { client.drop_view(prefix, ns_string, name).await }
                                })
                                .await?
                            {
                                Ok(_) => {}
                                // The view was already removed (a concurrent drop), which is
                                // an acceptable outcome for a cascade, so keep going.
                                Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {}
                                Err(e) => {
                                    return Err(Self::map_http_status_error(
                                        e.status(),
                                        format!(
                                            "Failed to drop view '{}' while cascading namespace drop: {e}",
                                            identifier.name
                                        ),
                                    ));
                                }
                            }
                        }
                    }
                    // The namespace itself is already gone; fall through to drop_single_namespace.
                    Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {}
                    // The views endpoint is optional in the Iceberg REST spec, so a catalog
                    // that does not implement it answers 405, 406, or 501.
                    Err(e)
                        if matches!(
                            e.status(),
                            Some(reqwest::StatusCode::METHOD_NOT_ALLOWED)
                                | Some(reqwest::StatusCode::NOT_ACCEPTABLE)
                                | Some(reqwest::StatusCode::NOT_IMPLEMENTED)
                        ) => {}
                    Err(e) => {
                        return Err(Self::map_http_status_error(
                            e.status(),
                            format!("Failed to list views while cascading namespace drop: {e}"),
                        ));
                    }
                }
            }

            drop_single_namespace(&target, !is_root || if_exists).await?;
        }

        Ok(())
    }

    async fn alter_database(
        &self,
        database: &Namespace,
        options: AlterDatabaseOptions,
    ) -> CatalogResult<()> {
        options.validate()?;
        let catalog_config = self.resolved_catalog_config().await?;
        self.require_endpoint(
            catalog_config,
            UPDATE_NAMESPACE_PROPERTIES_ENDPOINT,
            UPDATE_NAMESPACE_PROPERTIES_ENDPOINT_NO_PREFIX,
            "update namespace properties",
        )?;

        let (request, check_missing) = match options {
            AlterDatabaseOptions::SetProperties { properties } => {
                let updates = namespace_properties(properties);
                if updates.is_empty() {
                    return Ok(());
                }
                (
                    crate::r#gen::UpdateNamespacePropertiesRequest {
                        removals: None,
                        updates: Some(updates),
                    },
                    false,
                )
            }
            AlterDatabaseOptions::UnsetProperties { keys, if_exists } => {
                let mut seen = HashSet::new();
                let mut removals: Vec<String> = keys
                    .into_iter()
                    .map(|key| namespace_property_key(&key).to_owned())
                    .filter(|key| seen.insert(key.clone()))
                    .collect();
                if removals.is_empty() {
                    return Ok(());
                }
                // Check strict UNSET before mutating. For case-insensitive fields
                // also remove legacy spellings written by other clients.
                if !if_exists || seen.contains("comment") || seen.contains("location") {
                    let status = self.get_database(database).await?;
                    let mut existing: HashMap<&str, Vec<String>> = HashMap::new();
                    for (key, _) in &status.properties {
                        existing
                            .entry(namespace_property_key(key))
                            .or_default()
                            .push(key.clone());
                    }
                    let mut missing = Vec::new();
                    removals = removals
                        .into_iter()
                        .flat_map(|key| {
                            existing.remove(key.as_str()).unwrap_or_else(|| {
                                missing.push(key.clone());
                                vec![key]
                            })
                        })
                        .collect();
                    if !if_exists && !missing.is_empty() {
                        return Err(CatalogError::InvalidArgument(format!(
                            "Namespace {} does not have properties: {}",
                            quote_namespace_if_needed(database),
                            missing.join(", ")
                        )));
                    }
                }
                (
                    crate::r#gen::UpdateNamespacePropertiesRequest {
                        removals: Some(removals),
                        updates: None,
                    },
                    !if_exists,
                )
            }
            AlterDatabaseOptions::SetLocation { location } => (
                crate::r#gen::UpdateNamespacePropertiesRequest {
                    removals: None,
                    updates: Some(HashMap::from([("location".to_string(), location)])),
                },
                false,
            ),
        };

        let prefix = catalog_config.prefix().map(ToOwned::to_owned);
        let namespace = catalog_config.namespace_string(database)?;
        let response = self
            .with_auth_retry(|client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                let request = request.clone();
                async move { client.update_properties(prefix, namespace, request).await }
            })
            .await?
            .map(|response| response.inner)
            .map_err(|error| {
                if Self::is_endpoint_unsupported_status(error.status()) {
                    return self.unsupported_endpoint_error("update namespace properties", &error);
                }
                if error.status() == Some(reqwest::StatusCode::NOT_FOUND) {
                    if let Some(error_type) =
                        error.error_type().map(str::trim).filter(|t| !t.is_empty())
                        && (Self::is_namespace_not_found_error(
                            database,
                            error_type,
                            error.message(),
                        ) || error_type.eq_ignore_ascii_case("EntityNotFoundException"))
                    {
                        return CatalogError::NotFound(
                            CatalogObject::Namespace,
                            quote_namespace_if_needed(database),
                        );
                    }
                    if Self::is_unsupported_404_error(&error) {
                        return self
                            .unsupported_endpoint_error("update namespace properties", &error);
                    }
                }
                if Self::commit_state_is_unknown(&error) {
                    return CatalogError::CommitStateUnknown(
                        format!(
                            "Failed to confirm namespace property update for {}: {}",
                            quote_namespace_if_needed(database),
                            self.sanitized_api_error(&error)
                        )
                        .into(),
                    );
                }
                let message = format!(
                    "Failed to update properties for namespace {}: {}",
                    quote_namespace_if_needed(database),
                    self.sanitized_api_error(&error)
                );
                if matches!(
                    error.status(),
                    Some(
                        reqwest::StatusCode::BAD_REQUEST
                            | reqwest::StatusCode::UNPROCESSABLE_ENTITY
                    )
                ) {
                    return CatalogError::InvalidArgument(message);
                }
                Self::map_http_status_error(error.status(), message)
            })?;

        if check_missing
            && let Some(missing) = response.missing
            && !missing.is_empty()
        {
            return Err(CatalogError::InvalidArgument(format!(
                "Namespace {} does not have properties: {}",
                quote_namespace_if_needed(database),
                missing.join(", ")
            )));
        }

        Ok(())
    }

    async fn register_iceberg_table(
        &self,
        database: &Namespace,
        table: &str,
        metadata_file: &str,
    ) -> CatalogResult<Option<RegisteredIcebergSnapshot>> {
        let result = self
            .register_metadata_file(database, table, metadata_file)
            .await?;
        let metadata = result.metadata;
        let current_snapshot_id = metadata
            .refs
            .as_ref()
            .and_then(|refs| refs.0.get("main"))
            .map(|reference| reference.snapshot_id)
            .or(metadata.current_snapshot_id)
            .filter(|id| *id != -1);
        let Some(id) = current_snapshot_id else {
            return Ok(None);
        };
        let snapshot = metadata
            .snapshots
            .into_iter()
            .flatten()
            .find(|snapshot| snapshot.snapshot_id == id)
            .ok_or_else(|| {
                CatalogError::RemoteProtocol(format!("Missing registered Iceberg snapshot {id}"))
            })?;
        Ok(Some(RegisteredIcebergSnapshot {
            id,
            summary: snapshot.summary.additional_properties,
        }))
    }

    async fn unregister_iceberg_table(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<UnregisteredIcebergTable> {
        let catalog_config = self.resolved_catalog_config().await?;
        self.require_endpoint(
            catalog_config,
            UNREGISTER_TABLE_ENDPOINT,
            UNREGISTER_TABLE_ENDPOINT_NO_PREFIX,
            "unregister table",
        )?;
        let prefix = catalog_config.prefix().map(ToOwned::to_owned);
        let namespace = catalog_config.namespace_string(database)?;
        let table_name = table.to_string();
        let response = self
            .with_auth_retry(|client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                let table_name = table_name.clone();
                async move { client.unregister_table(prefix, namespace, table_name).await }
            })
            .await?;
        match response {
            Ok(response) => {
                self.table_s3_defaults.remove_table(database, table);
                let crate::r#gen::UnregisterTableResult {
                    metadata_location,
                    metadata,
                } = response.inner;
                let current_snapshot_id = metadata
                    .refs
                    .as_ref()
                    .and_then(|refs| refs.0.get("main"))
                    .map(|reference| reference.snapshot_id)
                    .or(metadata.current_snapshot_id)
                    .filter(|id| *id != -1);
                Ok(UnregisteredIcebergTable {
                    metadata_location,
                    current_snapshot_id,
                })
            }
            Err(error) => {
                if Self::is_endpoint_unsupported_status(error.status()) {
                    return Err(self.unsupported_endpoint_error("unregister table", &error));
                }
                if error.status() == Some(reqwest::StatusCode::NOT_FOUND) {
                    if let Some(error_type) =
                        error.error_type().map(str::trim).filter(|t| !t.is_empty())
                    {
                        if let Some(not_found) =
                            Self::map_not_found_error(database, table, error_type, error.message())
                        {
                            return Err(not_found);
                        }
                        if error_type.eq_ignore_ascii_case("EntityNotFoundException") {
                            if Self::is_entity_not_found_namespace_message(error.message()) {
                                return Err(CatalogError::NotFound(
                                    CatalogObject::Namespace,
                                    quote_namespace_if_needed(database),
                                ));
                            }
                            return Err(CatalogError::NotFound(
                                CatalogObject::Table,
                                format!(
                                    "{}.{}",
                                    quote_namespace_if_needed(database),
                                    quote_name_if_needed(table)
                                ),
                            ));
                        }
                    }
                    if Self::is_unsupported_404_error(&error) {
                        return Err(self.unsupported_endpoint_error("unregister table", &error));
                    }
                }
                if Self::commit_state_is_unknown(&error) {
                    self.table_s3_defaults.remove_table(database, table);
                    return Err(CatalogError::CommitStateUnknown(
                        format!(
                            "Failed to confirm Iceberg table unregistration for {}.{}: {}",
                            quote_namespace_if_needed(database),
                            quote_name_if_needed(table),
                            self.sanitized_api_error(&error)
                        )
                        .into(),
                    ));
                }
                let message = format!(
                    "Failed to unregister Iceberg table {}.{}: {}",
                    quote_namespace_if_needed(database),
                    quote_name_if_needed(table),
                    self.sanitized_api_error(&error)
                );
                if error.status() == Some(reqwest::StatusCode::BAD_REQUEST) {
                    return Err(CatalogError::InvalidArgument(message));
                }
                Err(Self::map_http_status_error(error.status(), message))
            }
        }
    }

    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        self.create_table_with_credentials(database, table, options)
            .await
            .map(|(status, _)| status)
    }

    async fn create_table_with_credentials(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<(TableStatus, TableStorageCredentialsUpdate)> {
        let CreateTableOptions {
            columns,
            comment,
            constraints,
            location,
            format,
            partition_by,
            sort_by,
            bucket_by,
            cluster_by: _,
            mode,
            properties,
            is_external: _,
            is_write_precondition,
        } = options;

        if !format.eq_ignore_ascii_case("iceberg") {
            return Err(CatalogError::NotSupported(format!(
                "Iceberg REST catalog cannot create '{format}' tables"
            )));
        }

        if mode.ignore_if_exists()
            && let Ok(existing) = self.get_table(database, table).await
        {
            return Ok((existing, TableStorageCredentialsUpdate::Unchanged));
        }

        if mode.is_replace() {
            return Err(CatalogError::NotSupported(
                "Replace table is not supported yet".to_string(),
            ));
        }

        if let Some(metadata_location) =
            sail_common_datafusion::catalog::managed::metadata_location_value(
                properties
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str())),
            )
        {
            let catalog_config = self.resolved_catalog_config().await?;
            let result = self
                .register_metadata_file(database, table, metadata_location)
                .await?;
            let initial_credentials = self.extract_initial_credentials(catalog_config, &result)?;
            let status = Self::load_table_result_to_status(&self.name, database, table, result)?;
            return Ok((status, initial_credentials));
        }

        let catalog_config = self.resolved_catalog_config().await?;
        let fields = columns_to_nested_fields(&columns)?;

        let struct_type = StructType::new(fields.clone());

        let (name_to_id, _id_to_name) =
            sail_iceberg::spec::SchemaBuilder::build_name_indexes(&struct_type);

        let identifier_field_ids = constraints
            .iter()
            .filter_map(|c| match c {
                CatalogTableConstraint::PrimaryKey { columns, .. } => Some(
                    columns
                        .iter()
                        .filter_map(|col_name| name_to_id.get(col_name).copied())
                        .collect::<Vec<_>>(),
                ),
                CatalogTableConstraint::Unique { .. } => None,
            })
            .flatten()
            .collect::<Vec<_>>();

        let schema = sail_iceberg::spec::Schema::builder()
            .with_fields(fields)
            .with_identifier_field_ids(identifier_field_ids.clone())
            .build()
            .map_err(|e| CatalogError::External(format!("Failed to build schema: {e}")))?;
        let partition_spec = build_partition_spec(&partition_by, bucket_by.as_ref(), &name_to_id)?;
        let write_order = build_sort_order(&sort_by, &name_to_id)?;

        let mut properties = properties;
        let minimum = normalize_iceberg_format_version(
            &mut properties,
            sail_iceberg::operations::helpers::format_version_for_schema(&schema),
        )?;
        let mut props = HashMap::new();
        if let Some(c) = comment {
            props.insert("comment".to_string(), c);
        }
        props.extend(properties);

        let request = crate::r#gen::CreateTableRequest {
            name: table.to_string(),
            location,
            schema: Box::new(crate::r#gen::Schema::try_from(schema)?),
            partition_spec: Some(Box::new(partition_spec)),
            write_order,
            stage_create: Some(false),
            properties: if props.is_empty() { None } else { Some(props) },
        };

        let prefix = catalog_config.prefix().map(ToOwned::to_owned);
        let namespace = catalog_config.namespace_string(database)?;
        let access_delegation = if self.options.vended_credentials {
            catalog_config.access_delegation().map(ToOwned::to_owned)
        } else {
            None
        };
        let response = self
            .with_auth_retry(|client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                let access_delegation = access_delegation.clone();
                let request = request.clone();
                async move {
                    client
                        .create_table(prefix, namespace, access_delegation, request)
                        .await
                }
            })
            .await?;
        let mut result = match response {
            Ok(response) => response.inner,
            Err(error) => {
                if self
                    .is_table_already_exists_conflict(catalog_config, database, table, &error)
                    .await
                {
                    return Err(CatalogError::AlreadyExists(
                        CatalogObject::Table,
                        table.to_string(),
                    ));
                }
                if error.status() == Some(reqwest::StatusCode::NOT_FOUND) {
                    return Err(CatalogError::NotFound(
                        CatalogObject::Namespace,
                        quote_namespace_if_needed(database),
                    ));
                }
                return Err(Self::map_http_status_error(
                    error.status(),
                    format!(
                        "Failed to create table: {}",
                        self.sanitized_api_error(&error)
                    ),
                ));
            }
        };

        Self::validate_created_table(&request, &result, minimum, is_write_precondition)?;
        if self.options.vended_credentials && access_delegation.is_some() {
            self.table_s3_defaults
                .record(database, table, result.config.as_ref());
        }
        if is_write_precondition {
            Self::validate_create_table_access_session_requirements(
                &self.name,
                database,
                table,
                catalog_config,
                &result,
            )?;
        }
        let mut initial_credentials = self.extract_initial_credentials(catalog_config, &result)?;
        if is_write_precondition
            && self.options.vended_credentials
            && matches!(
                initial_credentials,
                TableStorageCredentialsUpdate::NoneIssued
            )
            && result
                .storage_credentials
                .as_ref()
                .is_none_or(Vec::is_empty)
            && !Self::remote_signing_enabled(result.config.as_ref(), catalog_config)
        {
            // Install the complete set of routes before writing. A single lookup at
            // the table root would lose more specific data and metadata grants.
            initial_credentials = self
                .load_created_table_credentials(catalog_config, database, table, &mut result)
                .await?;
        }
        let status = Self::load_table_result_to_status(&self.name, database, table, result)?;
        Ok((status, initial_credentials))
    }

    async fn stage_table_replacement(
        &self,
        database: &Namespace,
        table: &str,
        options: StageTableOptions,
    ) -> CatalogResult<Option<StagedTableReplacement>> {
        use sail_common_datafusion::catalog::{
            LakehouseOperation, ReplacementAuthority, TableReplacement,
        };
        let StageTableOptions::Definition(options) = options else {
            return Err(CatalogError::UnsupportedCapability(
                "file-table migration or shallow clone in the Iceberg REST catalog".into(),
            ));
        };
        if !options.format.eq_ignore_ascii_case("iceberg")
            || !(options.mode.is_replace()
                || options.mode == sail_catalog::provider::CreateTableMode::Create)
            || options.bucket_by.is_some()
            || !options.constraints.is_empty()
            || options
                .columns
                .iter()
                .any(|column| column.generated_always_as.is_some() || column.identity.is_some())
        {
            return Err(CatalogError::NotSupported(
                "Iceberg REST replacement options".into(),
            ));
        }
        let mut property_updates = options.properties;
        if let Some(comment) = options.comment {
            property_updates.push(("comment".to_string(), comment));
        }
        let config = self.resolved_catalog_config().await?;
        let loaded = self
            .load_table_result(database, table, config.access_delegation())
            .await;
        let (result, existing) = match loaded {
            Ok(_) if !options.mode.is_replace() => {
                return Err(CatalogError::AlreadyExists(
                    CatalogObject::Table,
                    table.to_string(),
                ));
            }
            Ok(result) => {
                normalize_iceberg_format_version(&mut property_updates, FormatVersion::V1)?;
                (result, true)
            }
            Err(CatalogError::NotFound(CatalogObject::Table, _))
                if !options.mode.replace_requires_existing() =>
            {
                if self.stage_create_unsupported.load(Ordering::Relaxed) {
                    return Err(CatalogError::UnsupportedCapability(
                        "Staged Iceberg table creation is not supported by the catalog".to_string(),
                    ));
                }
                let fields = columns_to_nested_fields(&options.columns)?;
                let (names, _) = sail_iceberg::spec::SchemaBuilder::build_name_indexes(
                    &StructType::new(fields.clone()),
                );
                let schema = sail_iceberg::spec::Schema::builder()
                    .with_fields(fields)
                    .build()
                    .map_err(|error| CatalogError::External(error.to_string()))?;
                let minimum = normalize_iceberg_format_version(
                    &mut property_updates,
                    sail_iceberg::operations::helpers::format_version_for_schema(&schema),
                )?;
                let properties: HashMap<_, _> = property_updates
                    .iter()
                    .filter(|(key, _)| !key.starts_with("option."))
                    .cloned()
                    .collect();
                let partition_spec = build_partition_spec(&options.partition_by, None, &names)?;
                let request = crate::r#gen::CreateTableRequest {
                    name: table.to_string(),
                    location: options.location.clone(),
                    schema: Box::new(crate::r#gen::Schema::try_from(schema)?),
                    partition_spec: Some(Box::new(partition_spec)),
                    write_order: build_sort_order(&options.sort_by, &names)?,
                    stage_create: Some(true),
                    properties: Some(properties),
                };
                let prefix = config.prefix().map(ToOwned::to_owned);
                let namespace = config.namespace_string(database)?;
                let access_delegation = if self.options.vended_credentials {
                    config.access_delegation().map(ToOwned::to_owned)
                } else {
                    None
                };
                let response = self
                    .with_auth_retry(|client| {
                        let prefix = prefix.clone();
                        let namespace = namespace.clone();
                        let access_delegation = access_delegation.clone();
                        let request = request.clone();
                        async move {
                            client
                                .create_table(prefix, namespace, access_delegation, request)
                                .await
                        }
                    })
                    .await?;
                let staged_result = match response {
                    Ok(response) => response.inner,
                    Err(error) => {
                        if self
                            .is_table_already_exists_conflict(config, database, table, &error)
                            .await
                        {
                            return Err(CatalogError::AlreadyExists(
                                CatalogObject::Table,
                                table.to_string(),
                            ));
                        }
                        if Self::is_stage_create_unsupported(&error) {
                            self.stage_create_unsupported.store(true, Ordering::Relaxed);
                            return Err(CatalogError::UnsupportedCapability(format!(
                                "Staged Iceberg table creation is not supported by the catalog: {}",
                                self.sanitized_api_error(&error)
                            )));
                        }
                        if error.status() == Some(reqwest::StatusCode::NOT_FOUND) {
                            return Err(CatalogError::NotFound(
                                CatalogObject::Namespace,
                                quote_namespace_if_needed(database),
                            ));
                        }
                        return Err(Self::map_http_status_error(
                            error.status(),
                            format!(
                                "Failed to stage Iceberg table: {}",
                                self.sanitized_api_error(&error)
                            ),
                        ));
                    }
                };
                Self::validate_created_table(&request, &staged_result, minimum, false)?;
                if self.options.vended_credentials && access_delegation.is_some() {
                    self.table_s3_defaults
                        .record(database, table, staged_result.config.as_ref());
                }
                (staged_result, false)
            }
            Err(error) => return Err(error),
        };
        Self::validate_create_table_access_session_requirements(
            &self.name, database, table, config, &result,
        )?;
        let metadata_json = serde_json::to_string(&result.metadata)
            .map_err(|error| CatalogError::External(error.to_string()))?;
        let metadata: sail_iceberg::spec::TableMetadata = serde_json::from_str(&metadata_json)
            .map_err(|error| {
                CatalogError::External(format!(
                    "Invalid authoritative replacement metadata: {error}"
                ))
            })?;
        if metadata.table_uuid.is_none()
            || metadata.current_schema().is_none()
            || metadata.default_partition_spec().is_none()
        {
            return Err(CatalogError::InvalidArgument(
                "Incomplete authoritative replacement metadata".into(),
            ));
        }
        if existing
            && options.location.as_ref().is_some_and(|location| {
                location.trim_end_matches('/') != metadata.location.trim_end_matches('/')
            })
        {
            return Err(CatalogError::NotSupported(
                "relocating an Iceberg table during replacement".into(),
            ));
        }
        let mut catalog_table = vec![self.name.clone()];
        catalog_table.extend(Vec::<String>::from(database.clone()));
        catalog_table.push(table.to_string());
        let metadata_location = result.metadata_location.clone();
        let initial_credentials = self.extract_initial_credentials(config, &result)?;
        let status = Self::load_table_result_to_status(&self.name, database, table, result)?;
        let execution = sail_catalog::lakehouse::resolve_lakehouse_table_status(
            self.name.clone(),
            catalog_table.clone(),
            &status,
            LakehouseOperation::Write,
            &self.lakehouse_capabilities(),
        )
        .execution;
        let authority = if existing {
            ReplacementAuthority::IcebergRestExisting {
                metadata_json,
                metadata_location: metadata_location.ok_or_else(|| {
                    CatalogError::InvalidArgument(
                        "Existing REST table has no metadata location".into(),
                    )
                })?,
                execution,
            }
        } else {
            ReplacementAuthority::IcebergRestStagedCreate {
                metadata_json,
                execution,
            }
        };
        Ok(Some(StagedTableReplacement::new(
            TableReplacement {
                migration_backup: None,
                catalog_table,
                authority,
                require_existing: options.mode.replace_requires_existing(),
                existing,
                columns: options
                    .columns
                    .into_iter()
                    .map(|mut column| {
                        if let Some(comment) = column.comment {
                            column.metadata.entry("comment".into()).or_insert(comment);
                        }
                        if let Some(default) = column.default {
                            column
                                .metadata
                                .entry(
                                    sail_common_datafusion::column_features::ColumnFeatureKey::CurrentDefault
                                        .as_str()
                                        .into(),
                                )
                                .or_insert(default);
                        }
                        (
                            column.name,
                            column.data_type,
                            column.nullable,
                            column.metadata,
                        )
                    })
                    .collect(),
                location: metadata.location,
                comment: None,
                format: options.format,
                partition_by: options.partition_by,
                sort_by: options.sort_by,
                cluster_by: None,
                properties: metadata.properties.into_iter().collect(),
                property_updates,
                is_external: options.is_external,
            },
            initial_credentials,
        )))
    }

    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        let result = self.load_table_result(database, table, None).await?;
        Self::load_table_result_to_status(&self.name, database, table, result)
    }

    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let catalog_config = self.resolved_catalog_config().await?;
        let namespace = catalog_config.namespace_string(database)?;

        let identifiers = self
            .list_all_table_identifiers(catalog_config, namespace)
            .await?
            .map_err(|e| {
                if e.status() == Some(reqwest::StatusCode::NOT_FOUND) {
                    CatalogError::NotFound(
                        CatalogObject::Namespace,
                        quote_namespace_if_needed(database),
                    )
                } else {
                    Self::map_http_status_error(e.status(), format!("Failed to list tables: {e}"))
                }
            })?;

        Ok(identifiers
            .into_iter()
            .map(|identifier| TableStatus {
                catalog: Some(self.name.clone()),
                database: (*identifier.namespace).into(),
                name: identifier.name,
                kind: TableKind::Table {
                    columns: Vec::new(),
                    comment: None,
                    constraints: Vec::new(),
                    location: None,
                    format: "iceberg".to_string(),
                    partition_by: Vec::new(),
                    sort_by: Vec::new(),
                    bucket_by: None,
                    properties: Vec::new(),
                    is_external: true,
                },
                catalog_metadata: vec![],
            })
            .collect())
    }

    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        let catalog_config = self.resolved_catalog_config().await?;
        let DropTableOptions { if_exists, purge } = options;
        let prefix = catalog_config.prefix().map(ToOwned::to_owned);
        let namespace = catalog_config.namespace_string(database)?;
        let table_name = table.to_string();
        match self
            .with_auth_retry(|client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                let table_name = table_name.clone();
                async move {
                    client
                        .drop_table(prefix, namespace, table_name, Some(purge))
                        .await
                }
            })
            .await?
        {
            Ok(_) => {
                self.table_s3_defaults.remove_table(database, table);
                Ok(())
            }
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) && if_exists => {
                self.table_s3_defaults.remove_table(database, table);
                Ok(())
            }
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                if let Some(error_type) = e.error_type()
                    && let Some(not_found) =
                        Self::map_not_found_error(database, table, error_type, e.message())
                {
                    return Err(not_found);
                }
                Err(CatalogError::NotFound(
                    CatalogObject::Table,
                    format!(
                        "{}.{}",
                        quote_namespace_if_needed(database),
                        quote_name_if_needed(table)
                    ),
                ))
            }
            Err(e) => Err(Self::map_http_status_error(
                e.status(),
                format!("Failed to drop table: {e}"),
            )),
        }
    }

    async fn rename_table(
        &self,
        database: &Namespace,
        table: &str,
        destination_database: &Namespace,
        destination_table: &str,
    ) -> CatalogResult<()> {
        let config = self.resolved_catalog_config().await?;
        let prefix = config.prefix().map(ToOwned::to_owned);
        let body = crate::r#gen::RenameTableRequest {
            source: Box::new(crate::r#gen::TableIdentifier {
                name: table.into(),
                namespace: Box::new(crate::r#gen::Namespace(database.clone().into())),
            }),
            destination: Box::new(crate::r#gen::TableIdentifier {
                name: destination_table.into(),
                namespace: Box::new(crate::r#gen::Namespace(destination_database.clone().into())),
            }),
        };
        self.with_auth_retry(|client| {
            let prefix = prefix.clone();
            let body = body.clone();
            async move { client.rename_table(prefix, body).await }
        })
        .await?
        .map(|_| {
            self.table_s3_defaults.remove_table(database, table);
            self.table_s3_defaults
                .remove_table(destination_database, destination_table);
        })
        .map_err(|e| match e.status() {
            Some(reqwest::StatusCode::NOT_FOUND) => {
                if let Some(kind) = e.error_type() {
                    if Self::is_namespace_not_found_error(destination_database, kind, e.message()) {
                        return CatalogError::NotFound(
                            CatalogObject::Namespace,
                            Self::resolve_missing_rename_namespace(
                                database,
                                destination_database,
                                e.message(),
                            ),
                        );
                    }
                    if let Some(err) = Self::map_not_found_error(database, table, kind, e.message())
                    {
                        return err;
                    }
                }
                if Self::is_unsupported_404_error(&e) {
                    return self.unsupported_endpoint_error("rename table", &e);
                }
                CatalogError::External(format!(
                    "Failed to rename Iceberg table: {}",
                    self.sanitized_api_error(&e)
                ))
            }
            Some(reqwest::StatusCode::CONFLICT) => CatalogError::AlreadyExists(
                CatalogObject::Table,
                format!(
                    "{}.{}",
                    quote_namespace_if_needed(destination_database),
                    quote_name_if_needed(destination_table)
                ),
            ),
            Some(
                reqwest::StatusCode::METHOD_NOT_ALLOWED
                | reqwest::StatusCode::NOT_ACCEPTABLE
                | reqwest::StatusCode::NOT_IMPLEMENTED,
            ) => CatalogError::NotSupported(format!("Failed to rename Iceberg table: {e}")),
            status => {
                Self::map_http_status_error(status, format!("Failed to rename Iceberg table: {e}"))
            }
        })
    }

    async fn alter_table(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        let result = self.load_table_result(database, table, None).await?;
        let metadata = serde_json::to_vec(result.metadata.as_ref())
            .map_err(|error| CatalogError::External(error.to_string()))?;
        let metadata = sail_iceberg::spec::TableMetadata::from_json(&metadata)
            .map_err(|error| CatalogError::External(error.to_string()))?;
        let (requirements, updates) =
            sail_iceberg::ddl::catalog_alter_updates(&metadata, &(&options).into())
                .map_err(|error| CatalogError::InvalidArgument(error.to_string()))?;
        if updates.is_empty() {
            return Ok(());
        }
        let status = Self::load_table_result_to_status(&self.name, database, table, result)?;
        let mut catalog_table = vec![self.name.clone()];
        catalog_table.extend(Vec::<String>::from(database.clone()));
        catalog_table.push(table.to_string());
        let context = sail_catalog::lakehouse::resolve_lakehouse_table_status(
            self.name.clone(),
            catalog_table,
            &status,
            sail_common_datafusion::catalog::LakehouseOperation::Alter,
            &self.lakehouse_capabilities(),
        )
        .execution;
        self.commit_lakehouse_table(
            database,
            table,
            LakehouseCommitRequest {
                context,
                format: "iceberg".to_string(),
                requirements: requirements
                    .into_iter()
                    .map(serde_json::to_value)
                    .collect::<Result<_, _>>()
                    .map_err(|error| CatalogError::External(error.to_string()))?,
                updates: updates
                    .into_iter()
                    .map(serde_json::to_value)
                    .collect::<Result<_, _>>()
                    .map_err(|error| CatalogError::External(error.to_string()))?,
                payload: None,
            },
        )
        .await
        .and_then(|outcome| match outcome {
            LakehouseCommitOutcome::Committed { .. } | LakehouseCommitOutcome::Noop { .. } => {
                Ok(())
            }
            LakehouseCommitOutcome::StateUnknown { message } => {
                Err(CatalogError::CommitStateUnknown(message.into()))
            }
            LakehouseCommitOutcome::RetryableConflict { message } => {
                Err(CatalogError::Conflict(message))
            }
            LakehouseCommitOutcome::Rejected { message } => {
                Err(CatalogError::CommitRejected(message))
            }
        })
    }

    async fn commit_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        let LakehouseCommitRequest {
            context,
            format,
            requirements,
            updates,
            payload,
        } = request;
        if !format.eq_ignore_ascii_case("iceberg") {
            return Err(CatalogError::NotSupported(format!(
                "Iceberg REST catalog cannot commit '{format}' tables",
            )));
        }

        let catalog_config = self.resolved_catalog_config().await?;
        let namespace = catalog_config.namespace_string(database)?;
        let requirements = requirements
            .into_iter()
            .map(serde_json::from_value)
            .collect::<Result<Vec<crate::r#gen::TableRequirement>, _>>()
            .map_err(|e| {
                CatalogError::External(format!(
                    "Failed to parse Iceberg REST commit requirements: {e}"
                ))
            })?;
        let updates = updates
            .into_iter()
            .map(serde_json::from_value)
            .collect::<Result<Vec<crate::r#gen::TableUpdate>, _>>()
            .map_err(|e| {
                CatalogError::External(format!("Failed to parse Iceberg REST commit updates: {e}"))
            })?;
        let request = crate::r#gen::CommitTableRequest {
            identifier: Some(Box::new(crate::r#gen::TableIdentifier {
                namespace: Box::new(database.clone().into()),
                name: table.to_string(),
            })),
            requirements,
            updates,
        };
        let prefix = catalog_config.prefix().map(ToOwned::to_owned);
        let table_name = table.to_string();
        let response = self
            .with_auth_retry(|client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                let table_name = table_name.clone();
                let request = request.clone();
                async move {
                    client
                        .update_table(prefix, namespace, table_name, request)
                        .await
                }
            })
            .await?;
        if let Err(error) = &response
            && Self::commit_state_is_unknown(error)
        {
            return Ok(LakehouseCommitOutcome::StateUnknown {
                message: format!(
                    "Iceberg REST catalog commit for {}.{} may have succeeded: {error}. Check the table state before retrying",
                    quote_namespace_if_needed(database),
                    quote_name_if_needed(table)
                ),
            });
        }
        let response = response
            .map(|response| response.inner)
            .map_err(|e| match e {
                e if matches!(
                    e.status(),
                    Some(
                        reqwest::StatusCode::BAD_REQUEST
                            | reqwest::StatusCode::UNPROCESSABLE_ENTITY
                    )
                ) =>
                {
                    CatalogError::CommitRejected(format!(
                        "Iceberg REST catalog rejected commit for {}.{}: {e}",
                        quote_namespace_if_needed(database),
                        quote_name_if_needed(table)
                    ))
                }
                e if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => CatalogError::NotFound(
                    CatalogObject::Table,
                    format!(
                        "{}.{}",
                        quote_namespace_if_needed(database),
                        quote_name_if_needed(table)
                    ),
                ),
                e if e.status() == Some(reqwest::StatusCode::CONFLICT) => {
                    CatalogError::Conflict(format!(
                        "Iceberg REST catalog commit conflict for {}.{}: {e}",
                        quote_namespace_if_needed(database),
                        quote_name_if_needed(table)
                    ))
                }
                e if e.status() == Some(reqwest::StatusCode::UNAUTHORIZED) => {
                    CatalogError::Unauthorized(format!(
                        "Iceberg REST catalog commit unauthorized for {}.{}: {e}",
                        quote_namespace_if_needed(database),
                        quote_name_if_needed(table)
                    ))
                }
                e if e.status() == Some(reqwest::StatusCode::FORBIDDEN) => {
                    CatalogError::Forbidden(format!(
                        "Iceberg REST catalog commit forbidden for {}.{}: {e}",
                        quote_namespace_if_needed(database),
                        quote_name_if_needed(table)
                    ))
                }
                e if e.status() == Some(reqwest::StatusCode::TOO_MANY_REQUESTS) => {
                    CatalogError::RateLimited(format!(
                        "Iceberg REST catalog commit rate limited for {}.{}: {e}",
                        quote_namespace_if_needed(database),
                        quote_name_if_needed(table)
                    ))
                }
                e if e.status().is_some() => CatalogError::External(format!(
                    "Failed to commit Iceberg table {}.{}: {e}",
                    quote_namespace_if_needed(database),
                    quote_name_if_needed(table)
                )),
                e => CatalogError::External(format!("Failed to commit table: {e}")),
            })?;
        let payload = match payload {
            Some(payload) => Some(payload),
            None => Some(serde_json::to_value(response).map_err(|e| {
                CatalogError::CommitStateUnknown(
                    format!("Failed to serialize commit response: {e}").into(),
                )
            })?),
        };
        Ok(LakehouseCommitOutcome::Committed { context, payload })
    }

    async fn begin_table_access(
        &self,
        database: &Namespace,
        table: &str,
        request: BeginTableAccessRequest,
    ) -> CatalogResult<TableAccessSession> {
        let BeginTableAccessRequest {
            mut context,
            purpose: _,
        } = request;
        // A context from `get_lakehouse_table` usually has the session from that table load.
        let (rest_session, initial_credentials) = match context.rest_session.take() {
            Some(rest_session) => (rest_session, TableStorageCredentialsUpdate::Unchanged),
            None => {
                let catalog_config = self.resolved_catalog_config().await?;
                let access_delegation = catalog_config.access_delegation().map(ToOwned::to_owned);
                let result = self
                    .load_table_result(database, table, access_delegation.as_deref())
                    .await?;
                let rest_session = Self::rest_table_session_ref(
                    &self.name,
                    database,
                    table,
                    catalog_config,
                    &result,
                );
                let initial_credentials =
                    self.extract_initial_credentials(catalog_config, &result)?;
                (rest_session, initial_credentials)
            }
        };
        let server_side = match &rest_session.scan_planning_mode {
            Some(mode) => Self::normalize_scan_planning_mode(mode)? == "server",
            None => false,
        };
        if server_side {
            context.scan = ScanAuthority::IcebergRestServerSide;
        } else {
            context.scan = ScanAuthority::ClientLakeSource;
        }
        let reference = TableAccessSessionRef {
            fingerprint: rest_session.fingerprint.clone(),
        };
        context.access_session = Some(reference.clone());
        context.rest_session = Some(rest_session.clone());
        context.capability_fingerprint = CapabilityFingerprint(format!(
            "{}:{}",
            context.capability_fingerprint.0, rest_session.fingerprint
        ));
        let credential_scope = (rest_session.storage_credential_count > 0).then(|| {
            format!(
                "iceberg-rest:{}.{}",
                quote_namespace_if_needed(database),
                table
            )
        });
        Ok(TableAccessSession {
            reference,
            context: context.clone(),
            expires_at_ms: None,
            credential_scope,
            capability_fingerprint: context.capability_fingerprint,
            initial_credentials,
        })
    }

    async fn get_table_storage_credentials(
        &self,
        database: &Namespace,
        table: &str,
        request: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>> {
        if !self.options.vended_credentials {
            return Ok(None);
        }
        let catalog_config = self.resolved_catalog_config().await?;
        let cached_table_s3 = self.table_s3_defaults.get(database, table);
        let load_credentials_entries = self
            .load_credential_entries(catalog_config, database, table)
            .await?;
        if !load_credentials_entries.is_empty() {
            match select_refreshed_storage_credential(
                &request.location,
                catalog_config.properties.as_ref(),
                cached_table_s3.as_ref(),
                &load_credentials_entries,
                None,
            )? {
                RefreshedStorageCredential::RemoteSigning => return Ok(None),
                RefreshedStorageCredential::Vended(credentials) => {
                    let unseen_s3_without_endpoint = cached_table_s3.is_none()
                        && matches!(
                            &credentials.credential,
                            StorageCredential::S3 { endpoint, .. }
                                if endpoint.as_ref().is_none_or(|ep| ep.url.is_none())
                        );
                    if !unseen_s3_without_endpoint {
                        return Ok(Some(credentials));
                    }
                }
                RefreshedStorageCredential::NotFound => {}
            }
        }

        // A legacy server may put grants in the table config, or the endpoint
        // may be absent on an entry for a table we haven't loaded yet.
        let result = self
            .load_table_result(database, table, catalog_config.access_delegation())
            .await?;
        let entries = result
            .storage_credentials
            .as_deref()
            .filter(|entries| !entries.is_empty())
            .unwrap_or(&load_credentials_entries);
        match select_refreshed_storage_credential(
            &request.location,
            catalog_config.properties.as_ref(),
            None,
            entries,
            result.config.as_ref(),
        )? {
            RefreshedStorageCredential::Vended(credentials) => Ok(Some(credentials)),
            RefreshedStorageCredential::RemoteSigning | RefreshedStorageCredential::NotFound => {
                Ok(None)
            }
        }
    }

    async fn create_view(
        &self,
        database: &Namespace,
        view: &str,
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        let catalog_config = self.resolved_catalog_config().await?;

        let CreateViewOptions {
            resolution_context,
            columns,
            definition,
            if_not_exists,
            replace,
            comment,
            properties,
        } = options;

        let existing = if if_not_exists || replace {
            match self.load_view_result(database, view).await {
                Ok(existing) if if_not_exists => {
                    return Self::load_view_result_to_status(&self.name, database, view, existing);
                }
                Ok(existing) => Some(existing),
                Err(CatalogError::NotFound(CatalogObject::View, _)) => None,
                Err(error) => return Err(error),
            }
        } else {
            None
        };

        let mut fields = Vec::new();
        for col in columns.iter() {
            let CreateViewColumnOptions {
                type_metadata: _,
                query_name: _,
                name,
                data_type,
                nullable,
                comment,
            } = col;
            let field_type = arrow_type_to_iceberg(data_type).map_err(|e| {
                CatalogError::External(format!(
                    "Failed to convert Arrow type to Iceberg type for column '{name}': {e}"
                ))
            })?;
            // Use a placeholder field id of 0; after all fields are collected,
            // `SchemaEvolver::assign_schema_field_ids` assigns unique IDs
            // including for nested struct/list/map children.
            let mut field = NestedField::new(0, name.clone(), field_type, !nullable);
            if let Some(comment) = comment {
                field = field.with_doc(comment);
            }
            fields.push(Arc::new(field));
        }

        let schema = sail_iceberg::spec::Schema::builder()
            .with_fields(fields)
            .build()
            .map_err(|e| CatalogError::External(format!("Failed to build schema: {e}")))?;
        let schema = sail_iceberg::SchemaEvolver::assign_schema_field_ids(&schema)
            .map_err(|e| CatalogError::External(format!("Failed to assign field ids: {e}")))?;
        let schema = crate::r#gen::Schema::try_from(schema)?;

        let sql_representation = crate::r#gen::SqlViewRepresentation {
            r#type: "sql".to_string(),
            sql: definition,
            dialect: "spark".to_string(),
        };

        let timestamp_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);

        let view_version = crate::r#gen::ViewVersion {
            version_id: 1,
            timestamp_ms,
            schema_id: -1,
            summary: HashMap::new(),
            representations: vec![crate::r#gen::ViewRepresentation::SqlViewRepresentation(
                Box::new(sql_representation),
            )],
            default_catalog: resolution_context
                .as_ref()
                .map(|context| context.catalog.clone())
                .filter(|catalog| catalog != &self.name),
            default_namespace: Box::new(match resolution_context {
                Some(context) => crate::r#gen::Namespace(context.namespace),
                None => database.clone().into(),
            }),
        };

        let mut props = HashMap::new();
        let mut path = None;
        let mut location = None;
        for (k, v) in properties {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                if k.eq_ignore_ascii_case("path") {
                    path = Some(trimmed.to_string());
                } else if k.eq_ignore_ascii_case("location") {
                    location = Some(trimmed.to_string());
                }
            }
            props.insert(k, v);
        }
        if let Some(c) = comment {
            props.insert("comment".to_string(), c);
        }

        if location.is_none()
            && let Some(path) = path
        {
            props.insert("location".to_string(), path.clone());
            location = Some(path);
        }
        let request = crate::r#gen::CreateViewRequest {
            name: view.to_string(),
            location,
            schema: Box::new(schema),
            view_version: Box::new(view_version),
            properties: props,
        };

        if let Some(existing) = existing {
            return self
                .replace_view(database, view, &existing.metadata, request)
                .await;
        }

        let prefix = catalog_config.prefix().map(ToOwned::to_owned);
        let namespace = catalog_config.namespace_string(database)?;
        let result = match self
            .with_auth_retry(|client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                let request = request.clone();
                async move { client.create_view(prefix, namespace, request).await }
            })
            .await?
        {
            Ok(response) => response.inner,
            Err(e) if e.status() == Some(reqwest::StatusCode::CONFLICT) && if_not_exists => {
                match self.load_view_result(database, view).await {
                    Ok(existing) => existing,
                    Err(CatalogError::NotFound(_, _)) => {
                        return Err(CatalogError::AlreadyExists(
                            CatalogObject::View,
                            format!(
                                "{}.{}",
                                quote_namespace_if_needed(database),
                                quote_name_if_needed(view)
                            ),
                        ));
                    }
                    Err(err) => return Err(err),
                }
            }
            Err(e) if e.status() == Some(reqwest::StatusCode::CONFLICT) => {
                return Err(CatalogError::AlreadyExists(
                    CatalogObject::View,
                    format!(
                        "{}.{}",
                        quote_namespace_if_needed(database),
                        quote_name_if_needed(view)
                    ),
                ));
            }
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                return Err(CatalogError::NotFound(
                    CatalogObject::Namespace,
                    quote_namespace_if_needed(database),
                ));
            }
            Err(e) => {
                return Err(match e.status().map(|status| status.as_u16()) {
                    Some(405 | 406 | 501) => CatalogError::NotSupported("create view".to_string()),
                    _ => Self::map_http_status_error(
                        e.status(),
                        format!("Failed to create view: {e}"),
                    ),
                });
            }
        };

        Self::load_view_result_to_status(&self.name, database, view, result)
    }

    async fn get_view(&self, database: &Namespace, view: &str) -> CatalogResult<TableStatus> {
        let result = self.load_view_result(database, view).await?;
        Self::load_view_result_to_status(&self.name, database, view, result)
    }

    async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let catalog_config = self.resolved_catalog_config().await?;
        let namespace = catalog_config.namespace_string(database)?;

        let identifiers = self
            .list_all_view_identifiers(catalog_config, namespace)
            .await?
            .map_err(|e| match e {
                e if matches!(e.status(), Some(reqwest::StatusCode::NOT_FOUND)) => {
                    CatalogError::NotFound(
                        CatalogObject::Namespace,
                        quote_namespace_if_needed(database),
                    )
                }
                e if matches!(
                    e.status(),
                    Some(reqwest::StatusCode::METHOD_NOT_ALLOWED)
                        | Some(reqwest::StatusCode::NOT_ACCEPTABLE)
                        | Some(reqwest::StatusCode::NOT_IMPLEMENTED)
                ) =>
                {
                    CatalogError::NotSupported("list views".to_string())
                }
                e => Self::map_http_status_error(e.status(), format!("Failed to list views: {e}")),
            })?;
        let catalog = &self.name;
        Ok(identifiers
            .into_iter()
            .map(|identifier| TableStatus {
                catalog: Some(catalog.clone()),
                database: (*identifier.namespace).into(),
                name: identifier.name,
                kind: TableKind::View {
                    resolution_context: None,
                    definition: String::new(),
                    columns: Vec::new(),
                    comment: None,
                    properties: Vec::new(),
                },
                catalog_metadata: vec![],
            })
            .collect())
    }

    async fn drop_view(
        &self,
        database: &Namespace,
        view: &str,
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        let catalog_config = self.resolved_catalog_config().await?;
        let DropViewOptions { if_exists } = options;
        let prefix = catalog_config.prefix().map(ToOwned::to_owned);
        let namespace = catalog_config.namespace_string(database)?;
        let view_name = view.to_string();
        match self
            .with_auth_retry(|client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                let view_name = view_name.clone();
                async move { client.drop_view(prefix, namespace, view_name).await }
            })
            .await?
        {
            Ok(_) => Ok(()),
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) && if_exists => Ok(()),
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                if e.error_type()
                    .is_some_and(|t| t.trim() == "NoSuchNamespaceException")
                {
                    Err(CatalogError::NotFound(
                        CatalogObject::Namespace,
                        quote_namespace_if_needed(database),
                    ))
                } else {
                    Err(CatalogError::NotFound(
                        CatalogObject::View,
                        format!(
                            "{}.{}",
                            quote_namespace_if_needed(database),
                            quote_name_if_needed(view)
                        ),
                    ))
                }
            }
            Err(e)
                if matches!(
                    e.status(),
                    Some(
                        reqwest::StatusCode::METHOD_NOT_ALLOWED
                            | reqwest::StatusCode::NOT_ACCEPTABLE
                            | reqwest::StatusCode::NOT_IMPLEMENTED
                    )
                ) =>
            {
                Err(CatalogError::NotSupported("drop view".to_string()))
            }
            Err(e) => Err(Self::map_http_status_error(
                e.status(),
                format!("Failed to drop view: {e}"),
            )),
        }
    }

    async fn rename_view(
        &self,
        database: &Namespace,
        view: &str,
        destination_database: &Namespace,
        destination_view: &str,
    ) -> CatalogResult<()> {
        let catalog_config = self.resolved_catalog_config().await?;
        self.require_endpoint(
            catalog_config,
            RENAME_VIEW_ENDPOINT,
            RENAME_VIEW_ENDPOINT_NO_PREFIX,
            "rename view",
        )?;
        let prefix = catalog_config.prefix().map(ToOwned::to_owned);
        let body = crate::r#gen::RenameTableRequest {
            source: Box::new(crate::r#gen::TableIdentifier {
                name: view.into(),
                namespace: Box::new(crate::r#gen::Namespace(database.clone().into())),
            }),
            destination: Box::new(crate::r#gen::TableIdentifier {
                name: destination_view.into(),
                namespace: Box::new(crate::r#gen::Namespace(destination_database.clone().into())),
            }),
        };
        self.with_auth_retry(|client| {
            let prefix = prefix.clone();
            let body = body.clone();
            async move { client.rename_view(prefix, body).await }
        })
        .await?
        .map(|_| ())
        .map_err(|error| {
            if Self::is_endpoint_unsupported_status(error.status()) {
                return self.unsupported_endpoint_error("rename view", &error);
            }
            if error.status() == Some(reqwest::StatusCode::NOT_FOUND) {
                if let Some(error_type) =
                    error.error_type().map(str::trim).filter(|t| !t.is_empty())
                {
                    if error_type.eq_ignore_ascii_case("NoSuchViewException") {
                        return CatalogError::NotFound(
                            CatalogObject::View,
                            format!(
                                "{}.{}",
                                quote_namespace_if_needed(database),
                                quote_name_if_needed(view)
                            ),
                        );
                    }
                    if error_type.eq_ignore_ascii_case("NoSuchNamespaceException") {
                        return CatalogError::NotFound(
                            CatalogObject::Namespace,
                            Self::resolve_missing_rename_namespace(
                                database,
                                destination_database,
                                error.message(),
                            ),
                        );
                    }
                    if error_type.eq_ignore_ascii_case("EntityNotFoundException") {
                        if Self::is_entity_not_found_namespace_message(error.message()) {
                            return CatalogError::NotFound(
                                CatalogObject::Namespace,
                                Self::resolve_missing_rename_namespace(
                                    database,
                                    destination_database,
                                    error.message(),
                                ),
                            );
                        }
                        return CatalogError::NotFound(
                            CatalogObject::View,
                            format!(
                                "{}.{}",
                                quote_namespace_if_needed(database),
                                quote_name_if_needed(view)
                            ),
                        );
                    }
                }
                if Self::is_unsupported_404_error(&error) {
                    return self.unsupported_endpoint_error("rename view", &error);
                }
            }
            if error.status() == Some(reqwest::StatusCode::CONFLICT) {
                if error
                    .error_type()
                    .is_some_and(Self::is_view_already_exists_error_type)
                {
                    return CatalogError::AlreadyExists(
                        CatalogObject::View,
                        format!(
                            "{}.{}",
                            quote_namespace_if_needed(destination_database),
                            quote_name_if_needed(destination_view)
                        ),
                    );
                }
                return CatalogError::Conflict(format!(
                    "Failed to rename Iceberg view {}.{}: {}",
                    quote_namespace_if_needed(database),
                    quote_name_if_needed(view),
                    self.sanitized_api_error(&error)
                ));
            }
            if Self::commit_state_is_unknown(&error) {
                return CatalogError::CommitStateUnknown(
                    format!(
                        "Failed to confirm Iceberg view rename for {}.{}: {}",
                        quote_namespace_if_needed(database),
                        quote_name_if_needed(view),
                        self.sanitized_api_error(&error)
                    )
                    .into(),
                );
            }
            let message = format!(
                "Failed to rename Iceberg view {}.{}: {}",
                quote_namespace_if_needed(database),
                quote_name_if_needed(view),
                self.sanitized_api_error(&error)
            );
            if error.status() == Some(reqwest::StatusCode::BAD_REQUEST) {
                return CatalogError::InvalidArgument(message);
            }
            Self::map_http_status_error(error.status(), message)
        })
    }

    async fn register_iceberg_view(
        &self,
        database: &Namespace,
        view: &str,
        metadata_file: &str,
    ) -> CatalogResult<TableStatus> {
        if metadata_file.trim().is_empty() {
            return Err(CatalogError::InvalidArgument(
                "View metadata file location must not be empty".to_string(),
            ));
        }
        let catalog_config = self.resolved_catalog_config().await?;
        self.require_endpoint(
            catalog_config,
            REGISTER_VIEW_ENDPOINT,
            REGISTER_VIEW_ENDPOINT_NO_PREFIX,
            "register view",
        )?;
        let prefix = catalog_config.prefix().map(ToOwned::to_owned);
        let namespace = catalog_config.namespace_string(database)?;
        let request = crate::r#gen::RegisterViewRequest {
            name: view.to_owned(),
            metadata_location: metadata_file.to_owned(),
        };
        let response = self
            .with_auth_retry(|client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                let request = request.clone();
                async move { client.register_view(prefix, namespace, request).await }
            })
            .await?;
        match response {
            Ok(response) => validate_view_metadata(&response.inner.metadata)
                .and_then(|()| {
                    Self::load_view_result_to_status(&self.name, database, view, response.inner)
                })
                .map_err(|error| {
                    CatalogError::CommitStateUnknown(
                        format!(
                            "Iceberg REST view registration for {}.{} may have succeeded: {error}. Check the view state before retrying",
                            quote_namespace_if_needed(database),
                            quote_name_if_needed(view)
                        )
                        .into(),
                    )
                }),
            Err(error) => {
                if Self::is_endpoint_unsupported_status(error.status()) {
                    return Err(self.unsupported_endpoint_error("register view", &error));
                }
                if error.status() == Some(reqwest::StatusCode::NOT_FOUND) {
                    if let Some(error_type) =
                        error.error_type().map(str::trim).filter(|t| !t.is_empty())
                    {
                        if Self::is_namespace_not_found_error(database, error_type, error.message())
                            || error_type.eq_ignore_ascii_case("EntityNotFoundException")
                        {
                            return Err(CatalogError::NotFound(
                                CatalogObject::Namespace,
                                quote_namespace_if_needed(database),
                            ));
                        }
                        if error_type.eq_ignore_ascii_case("NotFoundException")
                            || error_type.eq_ignore_ascii_case("FileNotFoundException")
                            || error_type.eq_ignore_ascii_case("NoSuchFileException")
                        {
                            return Err(CatalogError::InvalidArgument(format!(
                                "Failed to register Iceberg view {}.{}: {}",
                                quote_namespace_if_needed(database),
                                quote_name_if_needed(view),
                                self.sanitized_api_error(&error)
                            )));
                        }
                    }
                    if Self::is_unsupported_404_error(&error) {
                        return Err(self.unsupported_endpoint_error("register view", &error));
                    }
                }
                if error.status() == Some(reqwest::StatusCode::CONFLICT) {
                    if error
                        .error_type()
                        .is_some_and(Self::is_view_already_exists_error_type)
                    {
                        return Err(CatalogError::AlreadyExists(
                            CatalogObject::View,
                            format!(
                                "{}.{}",
                                quote_namespace_if_needed(database),
                                quote_name_if_needed(view)
                            ),
                        ));
                    }
                    return Err(CatalogError::Conflict(format!(
                        "Failed to register Iceberg view {}.{}: {}",
                        quote_namespace_if_needed(database),
                        quote_name_if_needed(view),
                        self.sanitized_api_error(&error)
                    )));
                }
                if Self::commit_state_is_unknown(&error) {
                    return Err(CatalogError::CommitStateUnknown(
                        format!(
                            "Failed to confirm Iceberg view registration for {}.{}: {}",
                            quote_namespace_if_needed(database),
                            quote_name_if_needed(view),
                            self.sanitized_api_error(&error)
                        )
                        .into(),
                    ));
                }
                let message = format!(
                    "Failed to register Iceberg view {}.{}: {}",
                    quote_namespace_if_needed(database),
                    quote_name_if_needed(view),
                    self.sanitized_api_error(&error)
                );
                if error.status() == Some(reqwest::StatusCode::BAD_REQUEST) {
                    return Err(CatalogError::InvalidArgument(message));
                }
                Err(Self::map_http_status_error(error.status(), message))
            }
        }
    }
}

/// Finds an item by ID, falling back to the last item if not found or no ID is provided.
fn find_by_id_or_last<T, F>(items: Option<&Vec<T>>, id: Option<i32>, get_id: F) -> Option<&T>
where
    F: Fn(&T) -> Option<i32>,
{
    items.and_then(|items| {
        if let Some(id) = id {
            items
                .iter()
                .find(|item| get_id(item) == Some(id))
                .or_else(|| items.last())
        } else {
            items.last()
        }
    })
}

fn validate_view_metadata(metadata: &crate::r#gen::ViewMetadata) -> CatalogResult<()> {
    let version = metadata
        .versions
        .iter()
        .find(|version| version.version_id == metadata.current_version_id)
        .ok_or_else(|| CatalogError::External("View current version is missing".to_string()))?;
    if !metadata
        .schemas
        .iter()
        .any(|schema| schema.schema_id == Some(version.schema_id))
    {
        return Err(CatalogError::External(
            "View current schema is missing".to_string(),
        ));
    }
    if version.representations.is_empty() {
        return Err(CatalogError::External(
            "View SQL representation is missing".to_string(),
        ));
    }
    Ok(())
}

// Normalize only valid decimal type spellings, not arbitrary strings or a round-trip
// of the whole schema, which could discard metadata not understood by Sail's types.
fn normalize_view_type(data_type: &mut crate::r#gen::Type) {
    use crate::r#gen::Type;

    match data_type {
        Type::PrimitiveType(primitive) => {
            let spelling = primitive.0.to_ascii_lowercase();
            let Some((precision, scale)) = spelling
                .strip_prefix("decimal(")
                .and_then(|s| s.strip_suffix(')'))
                .and_then(|s| s.split_once(','))
            else {
                return;
            };
            let parse_parameter = |s: &str| -> Option<u32> {
                let s = s.trim_ascii();
                if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
                    return None;
                }
                s.parse().ok()
            };
            if let (Some(precision), Some(scale)) =
                (parse_parameter(precision), parse_parameter(scale))
                && (1..=38).contains(&precision)
                && scale <= precision
            {
                primitive.0 =
                    sail_iceberg::spec::types::PrimitiveType::Decimal { precision, scale }
                        .to_string();
            }
        }
        Type::StructType(struct_type) => {
            for field in &mut struct_type.fields {
                normalize_view_type(&mut field.r#type);
            }
        }
        Type::ListType(list) => normalize_view_type(&mut list.element),
        Type::MapType(map) => {
            normalize_view_type(&mut map.key);
            normalize_view_type(&mut map.value);
        }
    }
}

/// Iceberg schema identity includes field IDs, types, nullability, docs and identifiers,
/// but not the schema ID. Identifier IDs are a set; absent and empty are equivalent.
fn view_schema_key(schema: &crate::r#gen::Schema) -> CatalogResult<serde_json::Value> {
    let mut schema = schema.clone();
    schema.schema_id = None;
    let mut identifiers = schema.identifier_field_ids.take().unwrap_or_default();
    identifiers.sort_unstable();
    identifiers.dedup();
    schema.identifier_field_ids = Some(identifiers);
    for field in &mut schema.fields {
        normalize_view_type(&mut field.r#type);
    }
    serde_json::to_value(schema).map_err(|error| CatalogError::External(error.to_string()))
}

fn replace_view_request(
    metadata: &crate::r#gen::ViewMetadata,
    request: crate::r#gen::CreateViewRequest,
) -> CatalogResult<crate::r#gen::CommitViewRequest> {
    use crate::r#gen::{ViewRepresentation, ViewRequirement, ViewUpdate};

    validate_view_metadata(metadata)?;
    let crate::r#gen::CreateViewRequest {
        mut schema,
        mut view_version,
        location,
        properties,
        name: _,
    } = request;
    let current = metadata
        .versions
        .iter()
        .find(|version| version.version_id == metadata.current_version_id)
        .ok_or_else(|| CatalogError::External("View current version is missing".to_string()))?;
    let drop_dialect_allowed = properties
        .get("replace.drop-dialect.allowed")
        .or_else(|| {
            metadata
                .properties
                .as_ref()?
                .get("replace.drop-dialect.allowed")
        })
        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
    if !drop_dialect_allowed
        && current
            .representations
            .iter()
            .any(|representation| match representation {
                ViewRepresentation::SqlViewRepresentation(sql) => {
                    !sql.dialect.eq_ignore_ascii_case("spark")
                }
            })
    {
        return Err(CatalogError::InvalidArgument(
            "Cannot replace view due to loss of view dialects (replace.drop-dialect.allowed=false)"
                .to_string(),
        ));
    }

    let mut updates = Vec::new();
    let schema_key = view_schema_key(&schema)?;
    let mut schema_id = None;
    for existing in &metadata.schemas {
        if view_schema_key(existing)? == schema_key {
            schema_id = existing.schema_id;
            break;
        }
    }
    let new_schema = schema_id.is_none();
    let schema_id = match schema_id {
        Some(id) => id,
        None => metadata
            .schemas
            .iter()
            .filter_map(|schema| schema.schema_id)
            .max()
            .unwrap_or(-1)
            .checked_add(1)
            .ok_or_else(|| CatalogError::InvalidArgument("View schema ID overflow".to_string()))?,
    };
    if new_schema {
        schema.schema_id = Some(schema_id);
        updates.push(ViewUpdate::AddSchema {
            schema,
            last_column_id: None,
        });
    }

    // Match ViewMetadata.Builder's equivalence, including summaries but excluding
    // timestamps and IDs. Reusing a retained version must not use LAST_ADDED.
    let representations = serde_json::to_value(&view_version.representations)
        .map_err(|error| CatalogError::External(error.to_string()))?;
    let mut version_id = None;
    for existing in &metadata.versions {
        if existing.schema_id == schema_id
            && existing.summary == view_version.summary
            && existing.default_catalog == view_version.default_catalog
            && existing.default_namespace.0 == view_version.default_namespace.0
            && serde_json::to_value(&existing.representations)
                .map_err(|error| CatalogError::External(error.to_string()))?
                == representations
        {
            version_id = Some(existing.version_id);
            break;
        }
    }
    let version_id = match version_id {
        Some(id) => id,
        None => {
            view_version.version_id = metadata
                .versions
                .iter()
                .map(|version| version.version_id)
                .max()
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| {
                    CatalogError::InvalidArgument("View version ID overflow".to_string())
                })?;
            view_version.schema_id = if new_schema { -1 } else { schema_id };
            updates.push(ViewUpdate::AddViewVersion { view_version });
            -1
        }
    };
    updates.push(ViewUpdate::SetCurrentViewVersion {
        view_version_id: version_id,
    });

    // This reserved Spark property stores pre-alias query names, which are not
    // available here. Spark's Iceberg resolver projects by ordinal when it is absent.
    // Do not retain stale query names or replace them with potentially different aliases.
    const QUERY_COLUMN_NAMES: &str = "spark.query-column-names";
    if metadata
        .properties
        .as_ref()
        .is_some_and(|props| props.contains_key(QUERY_COLUMN_NAMES))
        && !properties.contains_key(QUERY_COLUMN_NAMES)
    {
        updates.push(ViewUpdate::RemoveProperties {
            removals: vec![QUERY_COLUMN_NAMES.to_string()],
        });
    }
    if !properties.is_empty() {
        updates.push(ViewUpdate::SetProperties {
            updates: properties,
        });
    }
    if let Some(location) = location {
        updates.push(ViewUpdate::SetLocation { location });
    }
    Ok(crate::r#gen::CommitViewRequest {
        identifier: None,
        requirements: Some(vec![ViewRequirement::AssertViewUuid {
            uuid: metadata.view_uuid.clone(),
        }]),
        updates,
    })
}

/// REST and the replacement writer both expect a single numeric format-version.
/// Leave the service default alone when the schema and caller require no version.
fn normalize_iceberg_format_version(
    properties: &mut Vec<(String, String)>,
    minimum: FormatVersion,
) -> CatalogResult<FormatVersion> {
    fn is_version(key: &str) -> bool {
        matches!(
            key.trim().to_ascii_lowercase().as_str(),
            "format-version"
                | "format_version"
                | "formatversion"
                | "metadata.format-version"
                | "metadata.format_version"
                | "metadata.formatversion"
        )
    }

    let mut requested = None;
    for (_, value) in properties.iter().filter(|(key, _)| is_version(key)) {
        let version = match value.trim().to_ascii_lowercase().as_str() {
            "1" | "v1" => FormatVersion::V1,
            "2" | "v2" => FormatVersion::V2,
            "3" | "v3" => FormatVersion::V3,
            value => {
                return Err(CatalogError::InvalidArgument(format!(
                    "unsupported Iceberg format-version: {value}"
                )));
            }
        };
        if requested.is_some_and(|previous| previous != version) {
            return Err(CatalogError::InvalidArgument(
                "conflicting Iceberg format-version properties".into(),
            ));
        }
        requested = Some(version);
    }
    let version = requested.unwrap_or(minimum).max(minimum);
    if requested.is_some() {
        properties.retain(|(key, _)| !is_version(key));
    }
    if requested.is_some() || minimum > FormatVersion::V1 {
        properties.push(("format-version".into(), (version as i32).to_string()));
    }
    Ok(version)
}

/// Converts table column options to Iceberg nested fields.
///
/// Ensures all fields (top-level and nested) receive sequential, unique field
/// IDs starting at 1 via `SchemaEvolver::assign_schema_field_ids`. This is
/// required because Iceberg uses field IDs for schema indexing and column
/// identity, and nested children produced by `arrow_type_to_iceberg` would
/// otherwise default to id 0 since the source `CreateTableColumnOptions` carry
/// no Iceberg field-id metadata.
fn columns_to_nested_fields(
    columns: &[CreateTableColumnOptions],
) -> CatalogResult<Vec<Arc<NestedField>>> {
    let mut fields = Vec::new();
    for col in columns.iter() {
        let CreateTableColumnOptions {
            metadata,
            name,
            data_type,
            nullable,
            comment,
            default,
            generated_always_as: _,
            identity: _,
        } = col;

        let arrow_field = arrow::datatypes::Field::new(name, data_type.clone(), *nullable)
            .with_metadata(metadata.iter().collect::<arrow::datatypes::Metadata>());
        let field_type = arrow_field_to_iceberg(&arrow_field)
            .map_err(CatalogError::DataFusionError)?
            .field_type
            .as_ref()
            .clone();

        // Use a placeholder field id of 0; after all fields are collected,
        // `SchemaEvolver::assign_schema_field_ids` assigns unique IDs including
        // for nested struct/list/map children.
        let mut field = NestedField::new(0, name.clone(), field_type, !nullable);
        if let Some(comment) = comment {
            field = field.with_doc(comment);
        }

        // Only concrete defaults require V3. An optional field with no
        // initial or write default already defaults to NULL.
        if let Some(default) = default {
            let literal = Literal::try_from_str(default, &field.field_type).map_err(|e| {
                CatalogError::InvalidArgument(format!(
                    "Failed to convert default value to Iceberg literal for column '{name}': {e}"
                ))
            })?;
            if let Some(literal) = literal {
                field = field
                    .with_initial_default(literal.clone())
                    .with_write_default(literal);
            } else if !nullable {
                return Err(CatalogError::InvalidArgument(format!(
                    "required column '{name}' cannot have a NULL default"
                )));
            }
        }

        fields.push(Arc::new(field));
    }

    let temp_schema = sail_iceberg::spec::Schema::builder()
        .with_fields(fields)
        .build()
        .map_err(|e| CatalogError::External(format!("Failed to build schema: {e}")))?;
    let assigned = sail_iceberg::SchemaEvolver::assign_schema_field_ids(&temp_schema)
        .map_err(|e| CatalogError::External(format!("Failed to assign field ids: {e}")))?;
    Ok(assigned.fields().to_vec())
}

/// Builds an Iceberg partition spec from partition fields and their field ID mappings.
fn build_partition_spec(
    partition_by: &[CatalogPartitionField],
    bucket_by: Option<&CatalogTableBucketBy>,
    name_to_id: &HashMap<String, i32>,
) -> CatalogResult<crate::r#gen::PartitionSpec> {
    let mut partition_spec_builder = sail_iceberg::PartitionSpec::builder();
    for field in partition_by {
        if let Some(&source_id) = name_to_id.get(&field.column) {
            let (transform, name) = match &field.transform {
                None | Some(PartitionTransform::Identity) => {
                    (sail_iceberg::Transform::Identity, field.column.clone())
                }
                Some(PartitionTransform::Year) => (
                    sail_iceberg::Transform::Year,
                    format!("{}_year", field.column),
                ),
                Some(PartitionTransform::Month) => (
                    sail_iceberg::Transform::Month,
                    format!("{}_month", field.column),
                ),
                Some(PartitionTransform::Day) => (
                    sail_iceberg::Transform::Day,
                    format!("{}_day", field.column),
                ),
                Some(PartitionTransform::Hour) => (
                    sail_iceberg::Transform::Hour,
                    format!("{}_hour", field.column),
                ),
                Some(PartitionTransform::Bucket(n)) => (
                    sail_iceberg::Transform::Bucket(*n),
                    format!("{}_bucket", field.column),
                ),
                Some(PartitionTransform::Truncate(w)) => (
                    sail_iceberg::Transform::Truncate(*w),
                    format!("{}_trunc", field.column),
                ),
            };
            partition_spec_builder = partition_spec_builder.add_field(source_id, &name, transform);
        }
    }
    if let Some(bucket_by) = bucket_by {
        let num_buckets = u32::try_from(bucket_by.num_buckets).map_err(|e| {
            CatalogError::InvalidArgument(format!("Invalid number of buckets: {e}"))
        })?;
        if num_buckets == 0 {
            return Err(CatalogError::InvalidArgument(
                "number of buckets must be a positive integer".to_string(),
            ));
        }
        for column in &bucket_by.columns {
            if let Some(&source_id) = name_to_id.get(column) {
                partition_spec_builder = partition_spec_builder.add_field(
                    source_id,
                    format!("{column}_bucket"),
                    sail_iceberg::Transform::Bucket(num_buckets),
                );
            }
        }
    }
    let spec = partition_spec_builder.build();
    Ok(crate::r#gen::PartitionSpec {
        spec_id: Some(spec.spec_id()),
        fields: spec
            .fields()
            .iter()
            .map(|f| crate::r#gen::PartitionField {
                field_id: Some(f.field_id),
                source_id: f.source_id,
                name: f.name.to_string(),
                transform: Box::new(crate::r#gen::Transform(f.transform.to_string())),
            })
            .collect(),
    })
}

fn build_sort_order(
    sort_by: &[CatalogTableSort],
    name_to_id: &HashMap<String, i32>,
) -> CatalogResult<Option<Box<crate::r#gen::SortOrder>>> {
    if sort_by.is_empty() {
        return Ok(None);
    }

    let mut sort_fields = Vec::new();
    for sort in sort_by {
        let (column, transform) = parse_sort_column(&sort.column)?;
        if let Some(&source_id) = name_to_id.get(&column) {
            sort_fields.push(sail_iceberg::spec::sort::SortField {
                source_id,
                source_ids: vec![],
                transform,
                direction: if sort.ascending {
                    sail_iceberg::spec::sort::SortDirection::Ascending
                } else {
                    sail_iceberg::spec::sort::SortDirection::Descending
                },
                null_order: sail_iceberg::spec::sort::NullOrder::Last, // TODO: Use specified null order when supported by `resolve_catalog_table_sort` in @crates/sail-plan/src/resolver/command/catalog/table.rs
            });
        }
    }

    if sort_fields.is_empty() {
        return Ok(None);
    }

    let order = sail_iceberg::spec::sort::SortOrder {
        order_id: 1,
        fields: sort_fields,
    };

    Ok(Some(Box::new(crate::r#gen::SortOrder {
        order_id: i32::try_from(order.order_id).map_err(|e| {
            CatalogError::External(format!("Failed to convert sort order ID to i32: {e}"))
        })?,
        fields: order
            .fields
            .iter()
            .map(|f| crate::r#gen::SortField {
                source_id: f.source_id,
                transform: Box::new(crate::r#gen::Transform(f.transform.to_string())),
                direction: if f.direction == sail_iceberg::spec::sort::SortDirection::Ascending {
                    Box::new(crate::r#gen::SortDirection::Asc)
                } else {
                    Box::new(crate::r#gen::SortDirection::Desc)
                },
                null_order: if f.null_order == sail_iceberg::spec::sort::NullOrder::First {
                    Box::new(crate::r#gen::NullOrder::NullsFirst)
                } else {
                    Box::new(crate::r#gen::NullOrder::NullsLast)
                },
            })
            .collect(),
    })))
}

/// Parses a catalog sort column into the Iceberg source column and transform.
///
/// The input is either a plain column name or a transform expression such as
/// `years(ts)`, `bucket(16, id)`, or `truncate(4, category)`.
fn parse_sort_column(column: &str) -> CatalogResult<(String, sail_iceberg::Transform)> {
    let column = column.trim();
    let Some((function, arguments)) = parse_transform_function(column) else {
        return Ok((column.to_string(), sail_iceberg::Transform::Identity));
    };

    let arguments = arguments.split(',').map(str::trim).collect::<Vec<_>>();

    match function.to_ascii_lowercase().as_str() {
        "year" | "years" => {
            parse_unary_sort_transform(function, arguments, sail_iceberg::Transform::Year)
        }
        "month" | "months" => {
            parse_unary_sort_transform(function, arguments, sail_iceberg::Transform::Month)
        }
        "day" | "days" => {
            parse_unary_sort_transform(function, arguments, sail_iceberg::Transform::Day)
        }
        "hour" | "hours" => {
            parse_unary_sort_transform(function, arguments, sail_iceberg::Transform::Hour)
        }
        "bucket" => {
            let [num_buckets_str, column] = arguments.as_slice() else {
                return Err(CatalogError::InvalidArgument(
                    "bucket sort transform expects bucket count and column".to_string(),
                ));
            };
            let num_buckets = num_buckets_str.parse::<u32>().map_err(|_| {
                CatalogError::InvalidArgument(format!(
                    "bucket count for sort transform must be a valid unsigned integer: {num_buckets_str}"
                ))
            })?;
            if num_buckets == 0 {
                return Err(CatalogError::InvalidArgument(
                    "bucket count for sort transform must be a positive integer".to_string(),
                ));
            }
            Ok((
                column.to_string(),
                sail_iceberg::Transform::Bucket(num_buckets),
            ))
        }
        "truncate" => {
            let [first, second] = arguments.as_slice() else {
                return Err(CatalogError::InvalidArgument(
                    "truncate sort transform expects width and column".to_string(),
                ));
            };
            let parse_positive_u32 =
                |s: &str| -> Option<u32> { s.parse::<u32>().ok().filter(|&w| w > 0) };
            if let Some(width) = parse_positive_u32(first) {
                Ok((second.to_string(), sail_iceberg::Transform::Truncate(width)))
            } else if let Some(width) = parse_positive_u32(second) {
                Ok((first.to_string(), sail_iceberg::Transform::Truncate(width)))
            } else {
                Err(CatalogError::InvalidArgument(format!(
                    "truncate sort transform requires one argument to be a positive integer width, got: {first}, {second}"
                )))
            }
        }
        _ => Err(CatalogError::InvalidArgument(format!(
            "Unsupported sort transform function: {function}"
        ))),
    }
}

fn parse_transform_function(column: &str) -> Option<(&str, &str)> {
    let column = column.strip_suffix(')')?;
    let (function, arguments) = column.split_once('(')?;
    Some((function.trim(), arguments))
}

fn parse_unary_sort_transform(
    function: &str,
    arguments: Vec<&str>,
    transform: sail_iceberg::Transform,
) -> CatalogResult<(String, sail_iceberg::Transform)> {
    let [column] = arguments.as_slice() else {
        return Err(CatalogError::InvalidArgument(format!(
            "{function} sort transform expects a single column"
        )));
    };
    Ok((column.to_string(), transform))
}

#[expect(clippy::unwrap_used, clippy::panic)]
#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::datatypes::{DataType, Field};
    use aws_config::BehaviorVersion;
    use aws_credential_types::Credentials;
    use sail_catalog::credentials::{
        BasicCatalogCredentials, EmptyCatalogCredentials, FileCatalogCredentials,
    };
    use sail_catalog::lakehouse::TableAccessPurpose;
    use sail_common::spec;
    use sail_common_datafusion::catalog::{
        CatalogProviderId, CatalogTableIdentity, CommitAuthority, LakehouseAuthority,
        LakehouseExecutionContext, LakehouseFormat, LakehouseOperation, MetadataPointerAuthority,
        TableLifecycle,
    };
    use tempfile::TempDir;
    use wiremock::matchers::{
        body_json, header, header_exists, header_regex, method, path, query_param,
        query_param_is_missing,
    };
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

    use super::*;

    #[test]
    fn partition_statistics_updates_round_trip_through_rest_commit() -> serde_json::Result<()> {
        use sail_iceberg::spec::{PartitionStatisticsFile, TableUpdate};

        for (update, expected) in [
            (
                TableUpdate::SetPartitionStatistics {
                    partition_statistics: PartitionStatisticsFile {
                        snapshot_id: 17,
                        statistics_path: "file:///stats.parquet".to_owned(),
                        file_size_in_bytes: 401,
                    },
                },
                serde_json::json!({"action": "set-partition-statistics", "partition-statistics": {
                    "snapshot-id": 17, "statistics-path": "file:///stats.parquet", "file-size-in-bytes": 401
                }}),
            ),
            (
                TableUpdate::RemovePartitionStatistics { snapshot_id: 17 },
                serde_json::json!({"action": "remove-partition-statistics", "snapshot-id": 17}),
            ),
        ] {
            let rest: crate::r#gen::TableUpdate =
                serde_json::from_value(serde_json::to_value(update)?)?;
            assert_eq!(serde_json::to_value(rest)?, expected);
        }
        Ok(())
    }

    struct TestContext {
        name: String,
        server: MockServer,
        catalog: IcebergRestCatalogProvider,
    }

    impl TestContext {
        async fn new(name: Option<&str>) -> Self {
            Self::new_with_properties(name, HashMap::new()).await
        }

        async fn new_with_properties(
            name: Option<&str>,
            properties: HashMap<String, String>,
        ) -> Self {
            Self::new_with_vended_credentials(name, properties, false).await
        }

        async fn new_with_vended_credentials(
            name: Option<&str>,
            properties: HashMap<String, String>,
            vended_credentials: bool,
        ) -> Self {
            let server = MockServer::start().await;

            Mock::given(method("GET"))
                .and(path("/v1/config"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "overrides": {
                        "warehouse": "s3://iceberg-catalog"
                    },
                    "defaults": {}
                })))
                .mount(&server)
                .await;

            let name_str = name.unwrap_or("");
            let mut props = properties;
            props.insert(REST_CATALOG_PROP_URI.to_string(), server.uri());
            let catalog = IcebergRestCatalogProvider::new(
                name_str.to_string(),
                test_options_with_vended_credentials(props, vended_credentials),
            )
            .unwrap();

            Self {
                name: name_str.to_string(),
                server,
                catalog,
            }
        }

        fn path(&self, suffix: &str) -> String {
            format!("/v1{suffix}")
        }

        async fn mock_get_json(&self, path_str: &str, response: serde_json::Value) {
            Mock::given(method("GET"))
                .and(path(path_str))
                .respond_with(ResponseTemplate::new(200).set_body_json(response))
                .mount(&self.server)
                .await;
        }

        async fn mock_post_json(&self, path_str: &str, response: serde_json::Value) {
            Mock::given(method("POST"))
                .and(path(path_str))
                .respond_with(ResponseTemplate::new(200).set_body_json(response))
                .mount(&self.server)
                .await;
        }

        async fn mock_delete(&self, path_str: &str) {
            Mock::given(method("DELETE"))
                .and(path(path_str))
                .respond_with(ResponseTemplate::new(204))
                .mount(&self.server)
                .await;
        }

        async fn mock_delete_404(&self, path_str: &str, error_type: &str, message: &str) {
            Mock::given(method("DELETE"))
                .and(path(path_str))
                .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                    "error": {
                        "message": message,
                        "type": error_type,
                        "code": 404
                    }
                })))
                .mount(&self.server)
                .await;
        }

        async fn commit_table(&self) -> CatalogResult<LakehouseCommitOutcome> {
            let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
            let context = LakehouseExecutionContext::catalog_table_context(
                CatalogProviderId(self.name.clone()),
                vec![self.name.clone(), "db1".to_string(), "table1".to_string()],
                CatalogTableIdentity {
                    table_id: None,
                    table_uri: Some("s3://bucket/table".to_string()),
                },
                LakehouseOperation::Write,
                LakehouseFormat::Iceberg,
                LakehouseAuthority::CatalogAuthoritative {
                    lifecycle: TableLifecycle::Managed,
                    pointer: MetadataPointerAuthority::IcebergRest,
                    commit: CommitAuthority::IcebergRestCommit,
                },
                ScanAuthority::ClientLakeSource,
            );
            self.catalog
                .commit_lakehouse_table(
                    &namespace,
                    "table1",
                    LakehouseCommitRequest {
                        context,
                        format: "iceberg".to_string(),
                        requirements: vec![],
                        updates: vec![],
                        payload: None,
                    },
                )
                .await
        }
    }

    fn table_read_access_request() -> BeginTableAccessRequest {
        let context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("test".to_string()),
            vec!["test".to_string(), "db1".to_string(), "table1".to_string()],
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some("s3://bucket/table".to_string()),
            },
            LakehouseOperation::Read,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::External,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        BeginTableAccessRequest {
            context,
            purpose: TableAccessPurpose::DataRead,
        }
    }

    async fn test_new_sigv4_state(sigv4: SigV4Options) -> SigV4State {
        let loader =
            aws_config::defaults(BehaviorVersion::latest()).credentials_provider(Credentials::new(
                "AKIDEXAMPLE",
                "secret",
                Some("token".to_string()),
                None,
                "test_new_sigv4_state",
            ));
        SigV4State::from_options_with_loader(&sigv4, loader)
            .await
            .unwrap()
    }

    fn signed(method_name: &str, path_name: &str, sigv4: &SigV4Options) -> wiremock::MockBuilder {
        let region = sigv4.region.as_deref().unwrap();
        let service = &sigv4.service;
        Mock::given(method(method_name))
            .and(path(path_name))
            .and(header_regex(
                "authorization",
                &format!(
                    "^AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/[^/]+/{region}/{service}/aws4_request"
                ),
            ))
            .and(header_exists("x-amz-date"))
            .and(header_exists("x-amz-content-sha256"))
            .and(header("x-amz-security-token", "token"))
    }

    fn test_options(properties: HashMap<String, String>) -> IcebergRestCatalogOptions {
        test_options_with_vended_credentials(properties, false)
    }

    fn test_options_with_vended_credentials(
        properties: HashMap<String, String>,
        vended_credentials: bool,
    ) -> IcebergRestCatalogOptions {
        IcebergRestCatalogOptions {
            credentials: Arc::new(EmptyCatalogCredentials),
            properties,
            sigv4: None,
            vended_credentials,
        }
    }

    fn simple_create_table_options() -> CreateTableOptions {
        CreateTableOptions {
            columns: vec![CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".to_string(),
                data_type: DataType::Int64,
                nullable: false,
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            }],
            comment: None,
            constraints: vec![],
            location: None,
            format: "iceberg".to_string(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode: spec::CreateTableMode::Create,
            properties: vec![],
            is_external: false,
            is_write_precondition: true,
        }
    }

    #[tokio::test]
    async fn replacement_stages_only_a_genuine_missing_table() {
        for (status, error_type, error_message, stages) in [
            (404, "NoSuchTableException", "test failure", true),
            (
                404,
                "EntityNotFoundException",
                "Table table1 not found.",
                true,
            ),
            (
                404,
                "EntityNotFoundException",
                "Database db1 not found.",
                false,
            ),
            (
                404,
                "EntityNotFoundException",
                "Catalog 123 not found.",
                false,
            ),
            (
                404,
                "EntityNotFoundException",
                "Catalog table-backup not found.",
                false,
            ),
            (
                404,
                "EntityNotFoundException",
                "Table version not found.",
                false,
            ),
            (404, "NoSuchNamespaceException", "test failure", false),
            (404, "NotFoundException", "test failure", false),
            (403, "ForbiddenException", "test failure", false),
            (503, "ServiceUnavailableException", "test failure", false),
        ] {
            for replace_only in [false, true] {
                let context = TestContext::new(Some("rest")).await;
                Mock::given(method("GET")).and(path("/v1/namespaces/db1/tables/table1"))
                    .respond_with(ResponseTemplate::new(status).set_body_json(serde_json::json!({"error":{"code":status,"type":error_type,"message":error_message}})))
                    .mount(&context.server).await;
                let mut response = create_table_response_with_access_session_hints();
                response
                    .as_object_mut()
                    .unwrap()
                    .remove("metadata-location");
                response["metadata"]["last-updated-ms"] = serde_json::json!(1);
                response["metadata"]["last-column-id"] = serde_json::json!(101);
                response["metadata"]["schemas"][0]["fields"][0]["id"] = serde_json::json!(101);
                response["metadata"]["partition-specs"] =
                    serde_json::json!([{"spec-id":0,"fields":[]}]);
                response["metadata"]["default-spec-id"] = serde_json::json!(0);
                response["metadata"]["last-partition-id"] = serde_json::json!(999);
                response["metadata"]["last-sequence-number"] = serde_json::json!(0);
                response["metadata"]["sort-orders"] =
                    serde_json::json!([{"order-id":0,"fields":[]}]);
                response["metadata"]["default-sort-order-id"] = serde_json::json!(0);
                Mock::given(method("POST"))
                    .and(path("/v1/namespaces/db1/tables"))
                    .and(wiremock::matchers::body_partial_json(
                        serde_json::json!({"stage-create":true}),
                    ))
                    .respond_with(ResponseTemplate::new(200).set_body_json(response))
                    .expect(u64::from(stages && !replace_only))
                    .mount(&context.server)
                    .await;
                let mut options = simple_create_table_options();
                options.mode = if replace_only {
                    spec::CreateTableMode::Replace
                } else {
                    spec::CreateTableMode::CreateOrReplace
                };
                let result = context
                    .catalog
                    .stage_table_replacement(
                        &Namespace::try_from(vec!["db1"]).unwrap(),
                        "table1",
                        options.into(),
                    )
                    .await;
                if stages && !replace_only {
                    let staged = result.unwrap().unwrap();
                    let replacement = staged.replacement;
                    assert!(!replacement.existing);
                    assert_eq!(replacement.location, "s3://bucket/table");
                    let serialized = serde_json::to_string(&replacement).unwrap();
                    assert!(!serialized.contains("storage-secret"));
                    assert!(!serialized.contains("AKIA-SECRET"));
                    let metadata: sail_iceberg::spec::TableMetadata =
                        serde_json::from_str(replacement.authority.rest_metadata().unwrap())
                            .unwrap();
                    assert_eq!(metadata.current_schema().unwrap().fields()[0].id, 101);
                } else {
                    assert!(result.is_err(), "{status} {error_type}");
                }
            }
        }
    }

    fn create_table_response_with_access_session_hints() -> serde_json::Value {
        serde_json::json!({
            "metadata-location": "s3://bucket/table/metadata/v1.metadata.json",
            "metadata": {
                "format-version": 2,
                "table-uuid": "12345678-1234-1234-1234-123456789012",
                "location": "s3://bucket/table",
                "current-schema-id": 0,
                "schemas": [
                    {
                        "type": "struct",
                        "schema-id": 0,
                        "fields": [
                            {
                                "id": 1,
                                "name": "id",
                                "required": true,
                                "type": "long"
                            }
                        ]
                    }
                ]
            },
            "config": {
                "s3.remote-signing-enabled": "true"
            },
            "storage-credentials": [
                {
                    "prefix": "s3://bucket/table",
                    "config": {
                        "s3.access-key-id": "AKIA-SECRET",
                        "s3.secret-access-key": "storage-secret"
                    }
                }
            ]
        })
    }

    fn create_table_response_with_server_side_scan_planning() -> serde_json::Value {
        let mut result = create_table_response_with_access_session_hints();
        result["config"]["scan-planning-mode"] = serde_json::json!("server");
        result
    }

    async fn load_merged_test_config(
        defaults: HashMap<String, String>,
        mut client_props: HashMap<String, String>,
        overrides: HashMap<String, String>,
        expected_config_warehouse: Option<&str>,
    ) -> CatalogConfig<'static> {
        let server = MockServer::start().await;
        let response = ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "defaults": defaults,
            "overrides": overrides
        }));

        if let Some(warehouse) = expected_config_warehouse {
            Mock::given(method("GET"))
                .and(path("/v1/config"))
                .and(query_param("warehouse", warehouse))
                .respond_with(response)
                .expect(1)
                .mount(&server)
                .await;
        } else {
            Mock::given(method("GET"))
                .and(path("/v1/config"))
                .and(query_param_is_missing("warehouse"))
                .respond_with(response)
                .expect(1)
                .mount(&server)
                .await;
        }

        client_props
            .entry(REST_CATALOG_PROP_URI.to_string())
            .or_insert_with(|| server.uri());

        let catalog =
            IcebergRestCatalogProvider::new("test".to_string(), test_options(client_props))
                .unwrap();

        let config = catalog.resolved_catalog_config().await.unwrap();
        config.clone()
    }

    #[tokio::test]
    async fn test_catalog_config_merge_precedence_for_properties() {
        let key = "rest-page-size".to_string();

        let config = load_merged_test_config(
            HashMap::from([(key.clone(), "defaults".to_string())]),
            HashMap::new(),
            HashMap::new(),
            None,
        )
        .await;
        assert_eq!(
            config.properties.get(&key).map(String::as_str),
            Some("defaults")
        );

        let config = load_merged_test_config(
            HashMap::from([(key.clone(), "defaults".to_string())]),
            HashMap::from([(key.clone(), "client".to_string())]),
            HashMap::new(),
            None,
        )
        .await;
        assert_eq!(
            config.properties.get(&key).map(String::as_str),
            Some("client")
        );

        let config = load_merged_test_config(
            HashMap::from([(key.clone(), "defaults".to_string())]),
            HashMap::from([(key.clone(), "client".to_string())]),
            HashMap::from([(key.clone(), "overrides".to_string())]),
            None,
        )
        .await;
        assert_eq!(
            config.properties.get(&key).map(String::as_str),
            Some("overrides")
        );
    }

    #[tokio::test]
    async fn test_uri_merge_matrix() {
        let config = load_merged_test_config(
            HashMap::from([(
                REST_CATALOG_PROP_URI.to_string(),
                "http://default.example".to_string(),
            )]),
            HashMap::new(),
            HashMap::new(),
            None,
        )
        .await;
        assert_ne!(config.uri().as_deref(), Some("http://default.example"));

        let config = load_merged_test_config(
            HashMap::new(),
            HashMap::new(),
            HashMap::from([(
                REST_CATALOG_PROP_URI.to_string(),
                "http://server.example".to_string(),
            )]),
            None,
        )
        .await;
        assert_eq!(config.uri().as_deref(), Some("http://server.example"));
    }

    #[tokio::test]
    async fn test_warehouse_merge_matrix() {
        let config =
            load_merged_test_config(HashMap::new(), HashMap::new(), HashMap::new(), None).await;
        assert_eq!(config.warehouse(), None);

        let config = load_merged_test_config(
            HashMap::from([(
                REST_CATALOG_PROP_WAREHOUSE.to_string(),
                "s3://default/warehouse".to_string(),
            )]),
            HashMap::new(),
            HashMap::new(),
            None,
        )
        .await;
        assert_eq!(
            config.warehouse().as_deref(),
            Some("s3://default/warehouse")
        );

        let config = load_merged_test_config(
            HashMap::from([(
                REST_CATALOG_PROP_WAREHOUSE.to_string(),
                "s3://default/warehouse".to_string(),
            )]),
            HashMap::from([(
                REST_CATALOG_PROP_WAREHOUSE.to_string(),
                "s3://client/warehouse".to_string(),
            )]),
            HashMap::new(),
            Some("s3://client/warehouse"),
        )
        .await;
        assert_eq!(config.warehouse().as_deref(), Some("s3://client/warehouse"));

        let config = load_merged_test_config(
            HashMap::from([(
                REST_CATALOG_PROP_WAREHOUSE.to_string(),
                "s3://default/warehouse".to_string(),
            )]),
            HashMap::from([(
                REST_CATALOG_PROP_WAREHOUSE.to_string(),
                "s3://client/warehouse".to_string(),
            )]),
            HashMap::from([(
                REST_CATALOG_PROP_WAREHOUSE.to_string(),
                "s3://server/warehouse".to_string(),
            )]),
            Some("s3://client/warehouse"),
        )
        .await;
        assert_eq!(config.warehouse().as_deref(), Some("s3://server/warehouse"));
    }

    #[tokio::test]
    async fn test_prefix_merge_matrix() {
        let config =
            load_merged_test_config(HashMap::new(), HashMap::new(), HashMap::new(), None).await;
        assert_eq!(config.prefix(), None);

        let config = load_merged_test_config(
            HashMap::from([(
                REST_CATALOG_PROP_PREFIX.to_string(),
                "default_prefix".to_string(),
            )]),
            HashMap::new(),
            HashMap::new(),
            None,
        )
        .await;
        assert_eq!(config.prefix(), Some("default_prefix"));

        let config = load_merged_test_config(
            HashMap::from([(
                REST_CATALOG_PROP_PREFIX.to_string(),
                "default_prefix".to_string(),
            )]),
            HashMap::from([(
                REST_CATALOG_PROP_PREFIX.to_string(),
                "client_prefix".to_string(),
            )]),
            HashMap::new(),
            None,
        )
        .await;
        assert_eq!(config.prefix(), Some("client_prefix"));

        let config = load_merged_test_config(
            HashMap::from([(
                REST_CATALOG_PROP_PREFIX.to_string(),
                "default_prefix".to_string(),
            )]),
            HashMap::from([(
                REST_CATALOG_PROP_PREFIX.to_string(),
                "client_prefix".to_string(),
            )]),
            HashMap::from([(
                REST_CATALOG_PROP_PREFIX.to_string(),
                "server_prefix".to_string(),
            )]),
            None,
        )
        .await;
        assert_eq!(config.prefix(), Some("server_prefix"));

        let config = load_merged_test_config(
            HashMap::new(),
            HashMap::from([(
                REST_CATALOG_PROP_PREFIX.to_string(),
                "client_prefix".to_string(),
            )]),
            HashMap::from([(REST_CATALOG_PROP_PREFIX.to_string(), " ".to_string())]),
            None,
        )
        .await;
        assert_eq!(config.prefix(), None);
    }

    #[tokio::test]
    async fn test_namespace_separator_merge_matrix() {
        let namespace =
            Namespace::try_from(vec!["accounting".to_string(), "tax".to_string()]).unwrap();

        let config =
            load_merged_test_config(HashMap::new(), HashMap::new(), HashMap::new(), None).await;
        assert_eq!(
            config.namespace_string(&namespace).unwrap(),
            "accounting\x1Ftax"
        );

        let config = load_merged_test_config(
            HashMap::from([(
                REST_CATALOG_PROP_NAMESPACE_SEPARATOR.to_string(),
                "/".to_string(),
            )]),
            HashMap::new(),
            HashMap::new(),
            None,
        )
        .await;
        assert_eq!(
            config.namespace_string(&namespace).unwrap(),
            "accounting/tax"
        );

        let config = load_merged_test_config(
            HashMap::from([(
                REST_CATALOG_PROP_NAMESPACE_SEPARATOR.to_string(),
                "/".to_string(),
            )]),
            HashMap::from([]),
            HashMap::new(),
            None,
        )
        .await;
        assert_eq!(
            config.namespace_string(&namespace).unwrap(),
            "accounting/tax"
        );

        let config = load_merged_test_config(
            HashMap::from([(
                REST_CATALOG_PROP_NAMESPACE_SEPARATOR.to_string(),
                "/".to_string(),
            )]),
            HashMap::from([]),
            HashMap::from([(
                REST_CATALOG_PROP_NAMESPACE_SEPARATOR.to_string(),
                "%7C".to_string(),
            )]),
            None,
        )
        .await;
        assert_eq!(
            config.namespace_string(&namespace).unwrap(),
            "accounting|tax"
        );

        let config = load_merged_test_config(
            HashMap::from([(
                REST_CATALOG_PROP_NAMESPACE_SEPARATOR.to_string(),
                "/".to_string(),
            )]),
            HashMap::from([]),
            HashMap::from([(
                REST_CATALOG_PROP_NAMESPACE_SEPARATOR.to_string(),
                " ".to_string(),
            )]),
            None,
        )
        .await;
        assert_eq!(
            config.namespace_string(&namespace).unwrap(),
            "accounting\x1Ftax"
        );
    }

    async fn test_list_databases_impl(name: Option<&str>) {
        let ctx = TestContext::new(name).await;

        ctx.mock_get_json(
            &ctx.path("/namespaces"),
            serde_json::json!({
                "namespaces": [
                    ["ns1", "ns11"],
                    ["ns2"]
                ]
            }),
        )
        .await;

        let databases = ctx.catalog.list_databases(None).await.unwrap();

        assert_eq!(databases.len(), 2);
        assert_eq!(
            databases[0].database,
            vec!["ns1".to_string(), "ns11".to_string()]
        );
        assert_eq!(databases[1].database, vec!["ns2".to_string()]);
    }

    #[tokio::test]
    async fn test_list_databases() {
        test_list_databases_impl(None).await;
        test_list_databases_impl(Some("test")).await;
    }

    async fn test_list_databases_parent_impl(name: Option<&str>) {
        let ctx = TestContext::new(name).await;
        let ns_path = ctx.path("/namespaces");

        Mock::given(method("GET"))
            .and(path(ns_path.as_str()))
            .and(query_param_is_missing("parent"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "namespaces": [
                    ["accounting"],
                    ["engineering"]
                ]
            })))
            .mount(&ctx.server)
            .await;

        Mock::given(method("GET"))
            .and(path(ns_path.as_str()))
            .and(query_param("parent", "accounting"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "namespaces": [
                    ["accounting", "tax"],
                    ["accounting", "payroll"]
                ]
            })))
            .mount(&ctx.server)
            .await;

        Mock::given(method("GET"))
            .and(path(ns_path.as_str()))
            .and(query_param("parent", "engineering"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "namespaces": [
                    ["engineering", "backend"],
                    ["engineering", "frontend"]
                ]
            })))
            .mount(&ctx.server)
            .await;

        let top_level = ctx.catalog.list_databases(None).await.unwrap();
        assert_eq!(top_level.len(), 2);
        assert_eq!(top_level[0].database, vec!["accounting".to_string()]);
        assert_eq!(top_level[1].database, vec!["engineering".to_string()]);

        let accounting_prefix = Namespace::try_from(vec!["accounting".to_string()]).unwrap();
        let accounting_children = ctx
            .catalog
            .list_databases(Some(&accounting_prefix))
            .await
            .unwrap();
        assert_eq!(accounting_children.len(), 2);
        assert_eq!(
            accounting_children[0].database,
            vec!["accounting".to_string(), "tax".to_string()]
        );
        assert_eq!(
            accounting_children[1].database,
            vec!["accounting".to_string(), "payroll".to_string()]
        );

        let engineering_prefix = Namespace::try_from(vec!["engineering".to_string()]).unwrap();
        let engineering_children = ctx
            .catalog
            .list_databases(Some(&engineering_prefix))
            .await
            .unwrap();
        assert_eq!(engineering_children.len(), 2);
        assert_eq!(
            engineering_children[0].database,
            vec!["engineering".to_string(), "backend".to_string()]
        );
        assert_eq!(
            engineering_children[1].database,
            vec!["engineering".to_string(), "frontend".to_string()]
        );
    }

    #[tokio::test]
    async fn test_list_databases_parent() {
        test_list_databases_parent_impl(None).await;
        test_list_databases_parent_impl(Some("test")).await;
    }

    async fn test_list_tables_impl(name: Option<&str>) {
        let ctx = TestContext::new(name).await;

        ctx.mock_get_json(
            &ctx.path("/namespaces/ns1/tables"),
            serde_json::json!({
                "identifiers": [
                    {
                        "namespace": ["ns1"],
                        "name": "table1"
                    },
                    {
                        "namespace": ["ns1"],
                        "name": "table2"
                    }
                ]
            }),
        )
        .await;

        let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();
        let tables = ctx.catalog.list_tables(&namespace).await.unwrap();

        assert_eq!(tables.len(), 2);
        assert_eq!(tables[0].name, "table1");
        assert_eq!(tables[1].name, "table2");

        assert!(matches!(tables[0].kind, TableKind::Table { .. }));
        assert!(matches!(tables[1].kind, TableKind::Table { .. }));
    }

    #[tokio::test]
    async fn test_list_tables() {
        test_list_tables_impl(None).await;
        test_list_tables_impl(Some("test")).await;
    }

    async fn test_list_views_impl(name: Option<&str>) {
        let ctx = TestContext::new(name).await;

        ctx.mock_get_json(
            &ctx.path("/namespaces/ns1/views"),
            serde_json::json!({
                "identifiers": [
                    {
                        "namespace": ["ns1"],
                        "name": "view1"
                    },
                    {
                        "namespace": ["ns1"],
                        "name": "view2"
                    }
                ]
            }),
        )
        .await;

        let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();
        let views = ctx.catalog.list_views(&namespace).await.unwrap();

        assert_eq!(views.len(), 2);
        assert_eq!(views[0].name, "view1");
        assert_eq!(views[1].name, "view2");

        assert!(matches!(views[0].kind, TableKind::View { .. }));
        assert!(matches!(views[1].kind, TableKind::View { .. }));
    }

    #[tokio::test]
    async fn test_list_views() {
        test_list_views_impl(None).await;
        test_list_views_impl(Some("test")).await;
    }

    #[tokio::test]
    async fn test_list_views_unsupported_endpoint() {
        for status in [405, 406, 501] {
            let ctx = TestContext::new(None).await;

            Mock::given(method("GET"))
                .and(path(ctx.path("/namespaces/ns1/views")))
                .respond_with(ResponseTemplate::new(status))
                .mount(&ctx.server)
                .await;

            let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();
            let error = ctx.catalog.list_views(&namespace).await.unwrap_err();

            assert!(matches!(error, CatalogError::NotSupported(_)));
        }
    }

    #[tokio::test]
    async fn test_get_view_unsupported_406() {
        let ctx = TestContext::new(None).await;

        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/ns1/views/v1")))
            .respond_with(ResponseTemplate::new(406))
            .mount(&ctx.server)
            .await;

        let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();
        let error = ctx.catalog.get_view(&namespace, "v1").await.unwrap_err();

        assert!(matches!(error, CatalogError::NotSupported(_)));
    }

    #[tokio::test]
    async fn test_get_table_glue_rest_error_mapping() {
        check_glue_rest_error_mapping(TestContext::new(None).await).await;
        let ctx = TestContext::new_with_properties(
            None,
            HashMap::from([("header.X-Api-Key".into(), "Q9x".into())]),
        )
        .await;
        check_glue_rest_error_mapping(ctx).await;
    }

    async fn check_glue_rest_error_mapping(ctx: TestContext) {
        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/db1/tables/missing")))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "code": 404,
                    "type": "EntityNotFoundException",
                    "message": "Table missing not found."
                }
            })))
            .mount(&ctx.server)
            .await;

        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/db1/tables/database")))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "code": 404,
                    "type": "EntityNotFoundException",
                    "message": "Table database not found."
                }
            })))
            .mount(&ctx.server)
            .await;

        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/missingdb/tables/table")))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "code": 404,
                    "type": "EntityNotFoundException",
                    "message": "Database missingdb not found."
                }
            })))
            .mount(&ctx.server)
            .await;

        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/missingns/tables/t1")))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "code": 404,
                    "type": "EntityNotFoundException",
                    "message": "Namespace missingns not found."
                }
            })))
            .mount(&ctx.server)
            .await;

        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/db1/tables/opaque")))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "code": 404,
                    "type": "EntityNotFoundException",
                    "message": "Catalog 123 not found."
                }
            })))
            .mount(&ctx.server)
            .await;

        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/db1%1Ftbl1/tables/snapshots")))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": {
                    "code": 400,
                    "type": "IllegalArgumentException",
                    "message": "Invalid namespace name."
                }
            })))
            .mount(&ctx.server)
            .await;

        let db1 = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let missing_err = ctx.catalog.get_table(&db1, "missing").await.unwrap_err();
        assert!(matches!(
            missing_err,
            CatalogError::NotFound(CatalogObject::Table, _)
        ));

        let table_named_db_err = ctx.catalog.get_table(&db1, "database").await.unwrap_err();
        assert!(matches!(
            table_named_db_err,
            CatalogError::NotFound(CatalogObject::Table, _)
        ));

        let missing_db = Namespace::try_from(vec!["missingdb".to_string()]).unwrap();
        let missing_db_err = ctx
            .catalog
            .get_table(&missing_db, "table")
            .await
            .unwrap_err();
        assert!(matches!(
            missing_db_err,
            CatalogError::NotFound(CatalogObject::Namespace, _)
        ));

        let missing_ns = Namespace::try_from(vec!["missingns".to_string()]).unwrap();
        let missing_ns_err = ctx.catalog.get_table(&missing_ns, "t1").await.unwrap_err();
        assert!(matches!(
            missing_ns_err,
            CatalogError::NotFound(CatalogObject::Namespace, _)
        ));

        let opaque_err = ctx.catalog.get_table(&db1, "opaque").await.unwrap_err();
        assert!(matches!(opaque_err, CatalogError::External(_)));

        let nested = Namespace::try_from(vec!["db1".to_string(), "tbl1".to_string()]).unwrap();
        let invalid_err = ctx
            .catalog
            .get_table(&nested, "snapshots")
            .await
            .unwrap_err();
        assert!(matches!(invalid_err, CatalogError::InvalidNamespace(_)));

        for (table, message) in [
            ("branch_dev", "Invalid table metadata."),
            ("branch_test", "Invalid namespace property: owner."),
            ("branch_prod", "Invalid namespace metadata."),
        ] {
            Mock::given(method("GET"))
                .and(path(
                    ctx.path(&format!("/namespaces/db1%1Ftbl1/tables/{table}")),
                ))
                .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                    "error": {
                        "code": 400,
                        "type": "IllegalArgumentException",
                        "message": message
                    }
                })))
                .mount(&ctx.server)
                .await;
            let invalid_table = ctx.catalog.get_table(&nested, table).await.unwrap_err();
            assert!(matches!(invalid_table, CatalogError::External(_)));
        }
    }

    #[tokio::test]
    async fn test_view_mutations_unsupported_endpoints() {
        for status in [405, 406, 501] {
            let ctx = TestContext::new(None).await;
            let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

            Mock::given(method("POST"))
                .and(path(ctx.path("/namespaces/ns1/views")))
                .respond_with(ResponseTemplate::new(status))
                .mount(&ctx.server)
                .await;

            Mock::given(method("DELETE"))
                .and(path(ctx.path("/namespaces/ns1/views/v1")))
                .respond_with(ResponseTemplate::new(status))
                .mount(&ctx.server)
                .await;

            let create_err = ctx
                .catalog
                .create_view(
                    &namespace,
                    "v1",
                    CreateViewOptions {
                        resolution_context: None,
                        columns: vec![],
                        definition: "SELECT 1".to_string(),
                        if_not_exists: false,
                        replace: false,
                        comment: None,
                        properties: vec![],
                    },
                )
                .await
                .unwrap_err();
            assert!(matches!(create_err, CatalogError::NotSupported(_)));

            let drop_err = ctx
                .catalog
                .drop_view(&namespace, "v1", DropViewOptions { if_exists: false })
                .await
                .unwrap_err();
            assert!(matches!(drop_err, CatalogError::NotSupported(_)));
        }
    }

    #[tokio::test]
    async fn test_replace_view_unsupported_406() {
        let ctx = TestContext::new(None).await;
        let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

        ctx.mock_get_json(
            &ctx.path("/namespaces/ns1/views/v1"),
            serde_json::json!({
                "metadata-location": "s3://bucket/ns1/v1/metadata/v1.metadata.json",
                "metadata": {
                    "view-uuid": "11111111-1111-1111-1111-111111111111",
                    "format-version": 1,
                    "location": "s3://bucket/ns1/v1",
                    "current-version-id": 1,
                    "versions": [{
                        "version-id": 1,
                        "schema-id": 0,
                        "timestamp-ms": 1700000000000_i64,
                        "summary": {},
                        "representations": [{
                            "type": "sql",
                            "sql": "SELECT 1 AS x",
                            "dialect": "spark"
                        }],
                        "default-namespace": ["ns1"]
                    }],
                    "version-log": [{
                        "timestamp-ms": 1700000000000_i64,
                        "version-id": 1
                    }],
                    "schemas": [{
                        "type": "struct",
                        "schema-id": 0,
                        "fields": [{
                            "id": 1,
                            "name": "x",
                            "required": false,
                            "type": "int"
                        }]
                    }],
                    "properties": {}
                }
            }),
        )
        .await;

        Mock::given(method("POST"))
            .and(path(ctx.path("/namespaces/ns1/views/v1")))
            .respond_with(ResponseTemplate::new(406))
            .mount(&ctx.server)
            .await;

        let err = ctx
            .catalog
            .create_view(
                &namespace,
                "v1",
                CreateViewOptions {
                    resolution_context: None,
                    columns: vec![],
                    definition: "SELECT 2 AS x".to_string(),
                    if_not_exists: false,
                    replace: true,
                    comment: None,
                    properties: vec![],
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::NotSupported(_)));
    }

    async fn test_drop_database_impl(name: Option<&str>) {
        let ctx = TestContext::new(name).await;

        ctx.mock_delete(&ctx.path("/namespaces/db1")).await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let result = ctx
            .catalog
            .drop_database(
                &namespace,
                DropDatabaseOptions {
                    if_exists: false,
                    cascade: false,
                },
            )
            .await;
        assert!(result.is_ok());

        ctx.mock_delete_404(
            &ctx.path("/namespaces/db2"),
            "NoSuchNamespaceException",
            "The given namespace does not exist",
        )
        .await;
        let namespace = Namespace::try_from(vec!["db2".to_string()]).unwrap();
        let result = ctx
            .catalog
            .drop_database(
                &namespace,
                DropDatabaseOptions {
                    if_exists: true,
                    cascade: false,
                },
            )
            .await;
        assert!(result.is_ok());

        ctx.mock_delete_404(
            &ctx.path("/namespaces/db3"),
            "NoSuchNamespaceException",
            "The given namespace does not exist",
        )
        .await;
        let namespace = Namespace::try_from(vec!["db3".to_string()]).unwrap();
        let result = ctx
            .catalog
            .drop_database(
                &namespace,
                DropDatabaseOptions {
                    if_exists: false,
                    cascade: false,
                },
            )
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_drop_database() {
        test_drop_database_impl(None).await;
        test_drop_database_impl(Some("test")).await;
    }

    async fn test_drop_database_cascade_propagates_table_drop_failure_impl(name: Option<&str>) {
        let ctx = TestContext::new(name).await;
        let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

        ctx.mock_get_json(
            &ctx.path("/namespaces/ns1/tables"),
            serde_json::json!({
                "identifiers": [
                    {
                        "namespace": ["ns1"],
                        "name": "table1"
                    }
                ]
            }),
        )
        .await;

        // The per-object table drop hits a real server error, so the cascade must abort.
        Mock::given(method("DELETE"))
            .and(path(ctx.path("/namespaces/ns1/tables/table1").as_str()))
            .respond_with(ResponseTemplate::new(500))
            .mount(&ctx.server)
            .await;

        // The namespace drop must never be attempted once a table drop fails.
        Mock::given(method("DELETE"))
            .and(path(ctx.path("/namespaces/ns1").as_str()))
            .respond_with(ResponseTemplate::new(204))
            .expect(0)
            .mount(&ctx.server)
            .await;

        let result = ctx
            .catalog
            .drop_database(
                &namespace,
                DropDatabaseOptions {
                    if_exists: false,
                    cascade: true,
                },
            )
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_drop_database_cascade_propagates_table_drop_failure() {
        test_drop_database_cascade_propagates_table_drop_failure_impl(None).await;
        test_drop_database_cascade_propagates_table_drop_failure_impl(Some("test")).await;
    }

    async fn test_drop_database_cascade_tolerates_missing_table_impl(name: Option<&str>) {
        let ctx = TestContext::new(name).await;
        let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

        ctx.mock_get_json(
            &ctx.path("/namespaces/ns1/tables"),
            serde_json::json!({
                "identifiers": [
                    {
                        "namespace": ["ns1"],
                        "name": "table1"
                    }
                ]
            }),
        )
        .await;

        // A concurrent removal leaves the table already gone; the cascade tolerates that.
        ctx.mock_delete_404(
            &ctx.path("/namespaces/ns1/tables/table1"),
            "NoSuchTableException",
            "The given table does not exist",
        )
        .await;

        ctx.mock_get_json(
            &ctx.path("/namespaces/ns1/views"),
            serde_json::json!({ "identifiers": [] }),
        )
        .await;

        // The cascade proceeds and drops the namespace itself.
        Mock::given(method("DELETE"))
            .and(path(ctx.path("/namespaces/ns1").as_str()))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&ctx.server)
            .await;

        let result = ctx
            .catalog
            .drop_database(
                &namespace,
                DropDatabaseOptions {
                    if_exists: false,
                    cascade: true,
                },
            )
            .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_drop_database_cascade_tolerates_missing_table() {
        test_drop_database_cascade_tolerates_missing_table_impl(None).await;
        test_drop_database_cascade_tolerates_missing_table_impl(Some("test")).await;
    }

    #[tokio::test]
    async fn test_drop_database_cascade_drops_child_namespaces() {
        let ctx = TestContext::new(None).await;
        let parent = Namespace::try_from(vec!["parentns".to_string()]).unwrap();

        ctx.mock_get_json(
            &ctx.path("/namespaces/parentns/tables"),
            serde_json::json!({ "identifiers": [] }),
        )
        .await;
        ctx.mock_get_json(
            &ctx.path("/namespaces/parentns/views"),
            serde_json::json!({ "identifiers": [] }),
        )
        .await;
        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces").as_str()))
            .and(query_param("parent", "parentns"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "namespaces": [
                    ["parentns", "childns", "leaf"],
                    ["parentns", "childns"],
                    ["unrelated"]
                ]
            })))
            .expect(1)
            .mount(&ctx.server)
            .await;

        // Some catalogs return a flattened list, with the leaf also listed under its parent.
        let leaf_path = "/namespaces/parentns%1Fchildns%1Fleaf";
        for kind in ["tables", "views"] {
            ctx.mock_get_json(
                &ctx.path(&format!("{leaf_path}/{kind}")),
                serde_json::json!({ "identifiers": [] }),
            )
            .await;
        }
        Mock::given(method("DELETE"))
            .and(path(ctx.path(leaf_path).as_str()))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&ctx.server)
            .await;
        let child_path = "/namespaces/parentns%1Fchildns";
        ctx.mock_get_json(
            &ctx.path(&format!("{child_path}/tables")),
            serde_json::json!({
                "identifiers": [{ "namespace": ["parentns", "childns"], "name": "t1" }]
            }),
        )
        .await;
        Mock::given(method("DELETE"))
            .and(path(ctx.path(&format!("{child_path}/tables/t1")).as_str()))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&ctx.server)
            .await;
        ctx.mock_get_json(
            &ctx.path(&format!("{child_path}/views")),
            serde_json::json!({ "identifiers": [] }),
        )
        .await;
        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces").as_str()))
            .and(query_param("parent", "parentns\x1fchildns"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "namespaces": [["parentns", "childns", "leaf"]]
            })))
            .expect(1)
            .mount(&ctx.server)
            .await;
        Mock::given(method("DELETE"))
            .and(path(ctx.path(child_path).as_str()))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&ctx.server)
            .await;
        Mock::given(method("DELETE"))
            .and(path(ctx.path("/namespaces/parentns").as_str()))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&ctx.server)
            .await;

        let result = ctx
            .catalog
            .drop_database(
                &parent,
                DropDatabaseOptions {
                    if_exists: false,
                    cascade: true,
                },
            )
            .await;
        assert!(result.is_ok(), "{result:?}");
        let deletes = ctx
            .server
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .filter(|request| request.method == "DELETE")
            .map(|request| request.url.path().to_string())
            .collect::<Vec<_>>();
        assert_eq!(
            deletes,
            [
                ctx.path(leaf_path),
                ctx.path(&format!("{child_path}/tables/t1")),
                ctx.path(child_path),
                ctx.path("/namespaces/parentns"),
            ]
        );
    }

    async fn test_drop_database_cascade_propagates_list_tables_failure_impl(name: Option<&str>) {
        let ctx = TestContext::new(name).await;
        let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

        // Listing the tables fails outright, which the cascade must surface.
        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/ns1/tables").as_str()))
            .respond_with(ResponseTemplate::new(500))
            .mount(&ctx.server)
            .await;

        // The namespace drop must never be attempted once the listing fails.
        Mock::given(method("DELETE"))
            .and(path(ctx.path("/namespaces/ns1").as_str()))
            .respond_with(ResponseTemplate::new(204))
            .expect(0)
            .mount(&ctx.server)
            .await;

        let result = ctx
            .catalog
            .drop_database(
                &namespace,
                DropDatabaseOptions {
                    if_exists: false,
                    cascade: true,
                },
            )
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_drop_database_cascade_propagates_list_tables_failure() {
        test_drop_database_cascade_propagates_list_tables_failure_impl(None).await;
        test_drop_database_cascade_propagates_list_tables_failure_impl(Some("test")).await;
    }

    async fn test_drop_database_cascade_tolerates_missing_views_endpoint_impl(name: Option<&str>) {
        let ctx = TestContext::new(name).await;
        let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

        ctx.mock_get_json(
            &ctx.path("/namespaces/ns1/tables"),
            serde_json::json!({ "identifiers": [] }),
        )
        .await;

        // A catalog without a views endpoint answers 405, which must not abort the cascade.
        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/ns1/views").as_str()))
            .respond_with(ResponseTemplate::new(405))
            .mount(&ctx.server)
            .await;

        Mock::given(method("DELETE"))
            .and(path(ctx.path("/namespaces/ns1").as_str()))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&ctx.server)
            .await;

        let result = ctx
            .catalog
            .drop_database(
                &namespace,
                DropDatabaseOptions {
                    if_exists: false,
                    cascade: true,
                },
            )
            .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_drop_database_cascade_tolerates_missing_views_endpoint() {
        test_drop_database_cascade_tolerates_missing_views_endpoint_impl(None).await;
        test_drop_database_cascade_tolerates_missing_views_endpoint_impl(Some("test")).await;
    }

    async fn test_drop_database_cascade_tolerates_unimplemented_views_endpoint_impl(
        name: Option<&str>,
    ) {
        // A catalog without a views endpoint may answer 406 or 501 instead of 405, which
        // must also be tolerated so the cascade still drops the namespace.
        for status in [406, 501] {
            let ctx = TestContext::new(name).await;
            let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

            ctx.mock_get_json(
                &ctx.path("/namespaces/ns1/tables"),
                serde_json::json!({ "identifiers": [] }),
            )
            .await;

            Mock::given(method("GET"))
                .and(path(ctx.path("/namespaces/ns1/views").as_str()))
                .respond_with(ResponseTemplate::new(status))
                .mount(&ctx.server)
                .await;

            Mock::given(method("DELETE"))
                .and(path(ctx.path("/namespaces/ns1").as_str()))
                .respond_with(ResponseTemplate::new(204))
                .expect(1)
                .mount(&ctx.server)
                .await;

            let result = ctx
                .catalog
                .drop_database(
                    &namespace,
                    DropDatabaseOptions {
                        if_exists: false,
                        cascade: true,
                    },
                )
                .await;
            assert!(result.is_ok(), "status={status}");
        }
    }

    #[tokio::test]
    async fn test_drop_database_cascade_tolerates_unimplemented_views_endpoint() {
        test_drop_database_cascade_tolerates_unimplemented_views_endpoint_impl(None).await;
        test_drop_database_cascade_tolerates_unimplemented_views_endpoint_impl(Some("test")).await;
    }

    async fn test_drop_database_cascade_propagates_view_drop_failure_impl(name: Option<&str>) {
        let ctx = TestContext::new(name).await;
        let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

        ctx.mock_get_json(
            &ctx.path("/namespaces/ns1/tables"),
            serde_json::json!({ "identifiers": [] }),
        )
        .await;
        ctx.mock_get_json(
            &ctx.path("/namespaces/ns1/views"),
            serde_json::json!({
                "identifiers": [
                    {
                        "namespace": ["ns1"],
                        "name": "view1"
                    }
                ]
            }),
        )
        .await;

        Mock::given(method("DELETE"))
            .and(path(ctx.path("/namespaces/ns1/views/view1").as_str()))
            .respond_with(ResponseTemplate::new(500))
            .mount(&ctx.server)
            .await;

        // The namespace drop must never be attempted once a view drop fails.
        Mock::given(method("DELETE"))
            .and(path(ctx.path("/namespaces/ns1").as_str()))
            .respond_with(ResponseTemplate::new(204))
            .expect(0)
            .mount(&ctx.server)
            .await;

        let result = ctx
            .catalog
            .drop_database(
                &namespace,
                DropDatabaseOptions {
                    if_exists: false,
                    cascade: true,
                },
            )
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_drop_database_cascade_propagates_view_drop_failure() {
        test_drop_database_cascade_propagates_view_drop_failure_impl(None).await;
        test_drop_database_cascade_propagates_view_drop_failure_impl(Some("test")).await;
    }

    async fn test_drop_database_cascade_propagates_list_views_failure_impl(name: Option<&str>) {
        let ctx = TestContext::new(name).await;
        let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

        ctx.mock_get_json(
            &ctx.path("/namespaces/ns1/tables"),
            serde_json::json!({ "identifiers": [] }),
        )
        .await;

        // A genuine views listing failure (not a missing endpoint) must abort the cascade.
        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/ns1/views").as_str()))
            .respond_with(ResponseTemplate::new(500))
            .mount(&ctx.server)
            .await;

        // The namespace drop must never be attempted once the listing fails.
        Mock::given(method("DELETE"))
            .and(path(ctx.path("/namespaces/ns1").as_str()))
            .respond_with(ResponseTemplate::new(204))
            .expect(0)
            .mount(&ctx.server)
            .await;

        let result = ctx
            .catalog
            .drop_database(
                &namespace,
                DropDatabaseOptions {
                    if_exists: false,
                    cascade: true,
                },
            )
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_drop_database_cascade_propagates_list_views_failure() {
        test_drop_database_cascade_propagates_list_views_failure_impl(None).await;
        test_drop_database_cascade_propagates_list_views_failure_impl(Some("test")).await;
    }

    async fn test_drop_database_cascade_tolerates_missing_namespace_impl(name: Option<&str>) {
        let ctx = TestContext::new(name).await;
        let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

        // The mandatory tables endpoint reports that the namespace is gone. No
        // optional views request should run after that definitive result.
        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/ns1/tables").as_str()))
            .respond_with(ResponseTemplate::new(404))
            .mount(&ctx.server)
            .await;
        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/ns1/views").as_str()))
            .respond_with(ResponseTemplate::new(500))
            .expect(0)
            .mount(&ctx.server)
            .await;

        // With if_exists set, the trailing namespace 404 is the success path.
        ctx.mock_delete_404(
            &ctx.path("/namespaces/ns1"),
            "NoSuchNamespaceException",
            "The given namespace does not exist",
        )
        .await;

        let result = ctx
            .catalog
            .drop_database(
                &namespace,
                DropDatabaseOptions {
                    if_exists: true,
                    cascade: true,
                },
            )
            .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_drop_database_cascade_tolerates_missing_namespace() {
        test_drop_database_cascade_tolerates_missing_namespace_impl(None).await;
        test_drop_database_cascade_tolerates_missing_namespace_impl(Some("test")).await;
    }

    async fn test_drop_table_impl(name: Option<&str>) {
        let ctx = TestContext::new(name).await;
        let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

        Mock::given(method("DELETE"))
            .and(path(ctx.path("/namespaces/ns1/tables/table1").as_str()))
            .and(query_param("purgeRequested", "true"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&ctx.server)
            .await;
        let result = ctx
            .catalog
            .drop_table(
                &namespace,
                "table1",
                DropTableOptions {
                    if_exists: false,
                    purge: true,
                },
            )
            .await;
        assert!(result.is_ok());

        Mock::given(method("DELETE"))
            .and(path(ctx.path("/namespaces/ns1/tables/table2").as_str()))
            .and(query_param("purgeRequested", "false"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&ctx.server)
            .await;
        let result = ctx
            .catalog
            .drop_table(
                &namespace,
                "table2",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
            )
            .await;
        assert!(result.is_ok());

        ctx.mock_delete_404(
            &ctx.path("/namespaces/ns1/tables/table3"),
            "NoSuchTableException",
            "The given table does not exist",
        )
        .await;
        let result = ctx
            .catalog
            .drop_table(
                &namespace,
                "table3",
                DropTableOptions {
                    if_exists: true,
                    purge: false,
                },
            )
            .await;
        assert!(result.is_ok());

        ctx.mock_delete_404(
            &ctx.path("/namespaces/ns1/tables/table3"),
            "NoSuchTableException",
            "The given table does not exist",
        )
        .await;
        let result = ctx
            .catalog
            .drop_table(
                &namespace,
                "table3",
                DropTableOptions {
                    if_exists: true,
                    purge: true,
                },
            )
            .await;
        assert!(result.is_ok());

        ctx.mock_delete_404(
            &ctx.path("/namespaces/ns1/tables/table4"),
            "NoSuchTableException",
            "The given table does not exist",
        )
        .await;
        let result = ctx
            .catalog
            .drop_table(
                &namespace,
                "table4",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
            )
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_drop_table() {
        test_drop_table_impl(None).await;
        test_drop_table_impl(Some("test")).await;
    }

    async fn test_drop_view_impl(name: Option<&str>) {
        let ctx = TestContext::new(name).await;
        let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

        ctx.mock_delete(&ctx.path("/namespaces/ns1/views/view1"))
            .await;
        let result = ctx
            .catalog
            .drop_view(&namespace, "view1", DropViewOptions { if_exists: false })
            .await;
        assert!(result.is_ok());

        ctx.mock_delete_404(
            &ctx.path("/namespaces/ns1/views/view2"),
            "NoSuchViewException",
            "The given view does not exist",
        )
        .await;
        let result = ctx
            .catalog
            .drop_view(&namespace, "view2", DropViewOptions { if_exists: true })
            .await;
        assert!(result.is_ok());

        ctx.mock_delete_404(
            &ctx.path("/namespaces/ns1/views/view3"),
            "NoSuchViewException",
            "The given view does not exist",
        )
        .await;
        let result = ctx
            .catalog
            .drop_view(&namespace, "view3", DropViewOptions { if_exists: false })
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_drop_view() {
        test_drop_view_impl(None).await;
        test_drop_view_impl(Some("test")).await;
    }

    async fn test_get_table_impl(name: Option<&str>) {
        let ctx = TestContext::new(name).await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();

        ctx.mock_get_json(
            &ctx.path("/namespaces/db1/tables/table1"),
            serde_json::json!({
                "metadata-location": "s3://bucket/table/metadata/v1.metadata.json",
                "metadata": {
                    "format-version": 2,
                    "table-uuid": "12345678-1234-1234-1234-123456789012",
                    "location": "s3://bucket/table",
                    "current-schema-id": 0,
                    "schemas": [
                        {
                            "type": "struct",
                            "schema-id": 0,
                            "fields": [
                                {
                                    "id": 1,
                                    "name": "id",
                                    "required": true,
                                    "type": "long"
                                },
                                {
                                    "id": 2,
                                    "name": "data",
                                    "required": false,
                                    "type": "string",
                                    "doc": "data column"
                                },
                                {
                                    "id": 3,
                                    "name": "category",
                                    "required": true,
                                    "type": "string"
                                }
                            ],
                            "identifier-field-ids": [1]
                        }
                    ],
                    "default-spec-id": 0,
                    "partition-specs": [
                        {
                            "spec-id": 0,
                            "fields": [
                                {
                                    "source-id": 3,
                                    "field-id": 1000,
                                    "name": "category",
                                    "transform": "identity"
                                }
                            ]
                        }
                    ],
                    "default-sort-order-id": 1,
                    "sort-orders": [
                        {
                            "order-id": 1,
                            "fields": [
                                {
                                    "source-id": 1,
                                    "transform": "identity",
                                    "direction": "asc",
                                    "null-order": "nulls-first"
                                }
                            ]
                        }
                    ],
                    "properties": {
                        "comment": "test table",
                        "owner": "test_user"
                    }
                }
            }),
        )
        .await;

        let result = ctx.catalog.get_table(&namespace, "table1").await.unwrap();

        assert_eq!(result.name, "table1");
        assert_eq!(result.catalog, Some(ctx.name));
        assert_eq!(result.database, vec!["db1".to_string()]);
        match result.kind {
            TableKind::Table {
                columns,
                comment,
                constraints,
                location,
                format,
                partition_by,
                sort_by,
                properties,
                ..
            } => {
                assert_eq!(columns.len(), 3);

                assert_eq!(columns[0].name, "id");
                assert!(!columns[0].nullable);
                assert!(!columns[0].is_partition);
                assert_eq!(columns[0].comment, None);

                assert_eq!(columns[1].name, "data");
                assert!(columns[1].nullable);
                assert_eq!(columns[1].comment, Some("data column".to_string()));

                assert_eq!(columns[2].name, "category");
                assert!(!columns[2].nullable);
                assert!(columns[2].is_partition);

                assert_eq!(comment, Some("test table".to_string()));
                assert_eq!(location, Some("s3://bucket/table".to_string()));
                assert_eq!(format, "iceberg");

                assert_eq!(
                    partition_by,
                    vec![CatalogPartitionField {
                        column: "category".to_string(),
                        transform: None,
                    }]
                );

                assert_eq!(sort_by.len(), 1);
                assert_eq!(sort_by[0].column, "id");
                assert!(sort_by[0].ascending);

                assert_eq!(constraints.len(), 1);
                match &constraints[0] {
                    CatalogTableConstraint::PrimaryKey { name, columns } => {
                        assert_eq!(name, &None);
                        assert_eq!(columns, &vec!["id".to_string()]);
                    }
                    _ => panic!("Expected PrimaryKey constraint"),
                }

                assert!(
                    properties
                        .iter()
                        .any(|(k, v)| k == "comment" && v == "test table")
                );
                assert!(
                    properties
                        .iter()
                        .any(|(k, v)| k == "owner" && v == "test_user")
                );
            }
            _ => panic!("Expected Table kind"),
        }
    }

    #[tokio::test]
    async fn test_get_table() {
        test_get_table_impl(None).await;
        test_get_table_impl(Some("test")).await;
    }

    #[tokio::test]
    async fn test_get_table_nested_partition_sort_identifier_and_void_fields() {
        let ctx = TestContext::new(Some("test")).await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();

        ctx.mock_get_json(
            &ctx.path("/namespaces/db1/tables/nestedtable"),
            serde_json::json!({
                "metadata-location": "s3://bucket/nested_table/metadata/v1.metadata.json",
                "metadata": {
                    "format-version": 2,
                    "table-uuid": "nested-table-uuid",
                    "location": "s3://bucket/nested_table",
                    "last-updated-ms": 1700000000000_i64,
                    "last-column-id": 6,
                    "current-schema-id": 0,
                    "schemas": [
                        {
                            "type": "struct",
                            "schema-id": 0,
                            "identifier-field-ids": [1, 4],
                            "fields": [
                                {"id": 1, "name": "id", "required": true, "type": "int"},
                                {
                                    "id": 2,
                                    "name": "s",
                                    "required": true,
                                    "type": {
                                        "type": "struct",
                                        "fields": [
                                            {
                                                "id": 3,
                                                "name": "inner",
                                                "required": true,
                                                "type": {
                                                    "type": "struct",
                                                    "fields": [
                                                        {"id": 4, "name": "b", "required": true, "type": "string"},
                                                        {"id": 5, "name": "flag", "required": false, "type": "boolean"}
                                                    ]
                                                }
                                            }
                                        ]
                                    }
                                },
                                {"id": 6, "name": "s.inner.b", "required": false, "type": "string"}
                            ]
                        }
                    ],
                    "default-spec-id": 1,
                    "partition-specs": [
                        {
                            "spec-id": 1,
                            "fields": [
                                {"source-id": 99, "field-id": 1000, "name": "dropped_col", "transform": " VOID "},
                                {"source-id": 4, "field-id": 1001, "name": "s.inner.b", "transform": "identity"},
                                {"source-id": 5, "field-id": 1002, "name": "s.inner.flag", "transform": "identity"}
                            ]
                        }
                    ],
                    "default-sort-order-id": 1,
                    "sort-orders": [
                        {
                            "order-id": 1,
                            "fields": [
                                {"source-id": 4, "transform": "identity", "direction": "desc", "null-order": "nulls-last"},
                                {"source-id": 1, "transform": "identity", "direction": "asc", "null-order": "nulls-first"}
                            ]
                        }
                    ]
                }
            }),
        )
        .await;

        let result = ctx
            .catalog
            .get_table(&namespace, "nestedtable")
            .await
            .unwrap();
        match result.kind {
            TableKind::Table {
                columns,
                partition_by,
                sort_by,
                constraints,
                ..
            } => {
                // Top-level dotted column `s.inner.b` (id=6) must not be marked as a partition
                // column when only nested `s.inner.b` (id=4) is partitioned.
                assert!(columns.iter().all(|c| !c.is_partition));
                assert_eq!(
                    partition_by,
                    vec![
                        CatalogPartitionField {
                            column: "s.inner.b".to_string(),
                            transform: None,
                        },
                        CatalogPartitionField {
                            column: "s.inner.flag".to_string(),
                            transform: None,
                        },
                    ]
                );
                // Leading nested sort field stops top-level sort_by extraction rather than
                // promoting the secondary `id` column or colliding with top-level `s.inner.b`.
                assert!(sort_by.is_empty());
                // Composite PK `[1, 4]` containing a nested field must not emit a false
                // single-column PK `["id"]` or reference nested `"s.inner.b"`.
                assert!(constraints.is_empty());
            }
            _ => panic!("Expected Table kind"),
        }

        // A top-level sort prefix before a nested sort key (and after a void sort field) is kept.
        ctx.mock_get_json(
            &ctx.path("/namespaces/db1/tables/mixedsort"),
            serde_json::json!({
                "metadata-location": "s3://bucket/mixedsort/metadata/v1.metadata.json",
                "metadata": {
                    "format-version": 2,
                    "table-uuid": "mixed-sort-uuid",
                    "location": "s3://bucket/mixedsort",
                    "last-updated-ms": 1700000000000_i64,
                    "last-column-id": 3,
                    "current-schema-id": 0,
                    "schemas": [
                        {
                            "type": "struct",
                            "schema-id": 0,
                            "fields": [
                                {"id": 1, "name": "id", "required": true, "type": "int"},
                                {
                                    "id": 2,
                                    "name": "s",
                                    "required": true,
                                    "type": {
                                        "type": "struct",
                                        "fields": [
                                            {"id": 3, "name": "b", "required": true, "type": "string"}
                                        ]
                                    }
                                }
                            ]
                        }
                    ],
                    "default-spec-id": 0,
                    "partition-specs": [{"spec-id": 0, "fields": []}],
                    "default-sort-order-id": 1,
                    "sort-orders": [
                        {
                            "order-id": 1,
                            "fields": [
                                {"source-id": 99, "transform": "void", "direction": "asc", "null-order": "nulls-first"},
                                {"source-id": 1, "transform": "identity", "direction": "desc", "null-order": "nulls-last"},
                                {"source-id": 3, "transform": "identity", "direction": "asc", "null-order": "nulls-first"}
                            ]
                        }
                    ]
                }
            }),
        )
        .await;

        let mixed = ctx
            .catalog
            .get_table(&namespace, "mixedsort")
            .await
            .unwrap();
        match mixed.kind {
            TableKind::Table { sort_by, .. } => {
                assert_eq!(
                    sort_by,
                    vec![CatalogTableSort {
                        column: "id".to_string(),
                        ascending: false,
                    }]
                );
            }
            _ => panic!("Expected Table kind"),
        }
    }

    #[tokio::test]
    async fn create_table_allows_rest_access_session_hints() {
        let ctx = TestContext::new(Some("test")).await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();

        ctx.mock_post_json(
            &ctx.path("/namespaces/db1/tables"),
            create_table_response_with_access_session_hints(),
        )
        .await;

        let status = ctx
            .catalog
            .create_table(&namespace, "table1", simple_create_table_options())
            .await
            .unwrap();

        assert_eq!(status.name, "table1");
    }

    #[tokio::test]
    async fn create_table_fetches_missing_credentials_only_before_writing() -> CatalogResult<()> {
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        for (write, empty_array) in [(true, false), (true, true), (false, true)] {
            let ctx =
                TestContext::new_with_vended_credentials(Some("rest"), HashMap::new(), true).await;
            let mut response = create_table_response_with_access_session_hints();
            response["config"] = serde_json::json!({});
            if empty_array {
                response["storage-credentials"] = serde_json::json!([]);
            } else {
                response
                    .as_object_mut()
                    .unwrap()
                    .remove("storage-credentials");
            }
            ctx.mock_post_json(&ctx.path("/namespaces/db1/tables"), response)
                .await;
            let mut fresh = create_table_response_with_access_session_hints();
            fresh["config"] = serde_json::json!({});
            fresh["storage-credentials"]
                .as_array_mut()
                .unwrap()
                .push(serde_json::json!({
                    "prefix": "s3://bucket/table/data",
                    "config": {"s3.remote-signing-enabled": "true"}
                }));
            let entries = if empty_array {
                serde_json::json!([])
            } else {
                fresh["storage-credentials"].clone()
            };
            Mock::given(method("GET"))
                .and(path(ctx.path("/namespaces/db1/tables/table1/credentials")))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!({"storage-credentials": entries})),
                )
                .expect(u64::from(write))
                .mount(&ctx.server)
                .await;
            Mock::given(method("GET"))
                .and(path(ctx.path("/namespaces/db1/tables/table1")))
                .respond_with(ResponseTemplate::new(200).set_body_json(fresh))
                .expect(u64::from(write && empty_array))
                .mount(&ctx.server)
                .await;
            let mut options = simple_create_table_options();
            options.is_write_precondition = write;
            let (_, update) = ctx
                .catalog
                .create_table_with_credentials(&namespace, "table1", options)
                .await
                .unwrap();
            if write {
                use sail_common_datafusion::catalog::ScopedStorageCredentials;
                let TableStorageCredentialsUpdate::Provided(routes) = update else {
                    return Err(CatalogError::Internal("expected scoped grants".into()));
                };
                assert!(
                    routes
                        .iter()
                        .any(|route| route.location == "s3://bucket/table"
                            && matches!(route.credentials, ScopedStorageCredentials::Vended(_)))
                );
                assert!(
                    routes
                        .iter()
                        .any(|route| route.location == "s3://bucket/table/data"
                            && matches!(route.credentials, ScopedStorageCredentials::DefaultStore))
                );
            } else {
                assert!(matches!(update, TableStorageCredentialsUpdate::NoneIssued));
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn create_table_reloads_missing_root_without_losing_scoped_decisions() -> CatalogResult<()>
    {
        use sail_common_datafusion::catalog::ScopedStorageCredentials;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        for (status, prefix, signing, legacy) in [
            (403, "", false, false),
            (200, "s3://bucket/table/data", false, false),
            (200, "s3://bucket/table/data", false, true),
            (200, "s3://bucket/table/data", true, true),
            (200, "s3://bucket/table", true, false),
        ] {
            let ctx =
                TestContext::new_with_vended_credentials(Some("rest"), HashMap::new(), true).await;
            let mut response = create_table_response_with_access_session_hints();
            response["config"] = serde_json::json!({});
            let mut fresh = response.clone();
            response["storage-credentials"] = serde_json::json!([]);
            ctx.mock_post_json(&ctx.path("/namespaces/db1/tables"), response)
                .await;
            let mut entry = fresh["storage-credentials"][0].clone();
            entry["prefix"] = serde_json::json!(prefix);
            if signing {
                entry["config"] = serde_json::json!({"s3.remote-signing-enabled": "true"});
            }
            if legacy {
                fresh["config"] = fresh["storage-credentials"][0]["config"].clone();
                fresh["storage-credentials"] = serde_json::json!([]);
            }
            let reply = if status == 403 {
                serde_json::json!({"error": {"code":403, "type":"ForbiddenException", "message":"not issued"}})
            } else {
                serde_json::json!({"storage-credentials":[entry]})
            };
            Mock::given(method("GET"))
                .and(path(ctx.path("/namespaces/db1/tables/table1/credentials")))
                .respond_with(ResponseTemplate::new(status).set_body_json(reply))
                .expect(1)
                .mount(&ctx.server)
                .await;
            let remote_root = prefix == "s3://bucket/table";
            Mock::given(method("GET"))
                .and(path(ctx.path("/namespaces/db1/tables/table1")))
                .respond_with(ResponseTemplate::new(200).set_body_json(fresh))
                .expect(u64::from(!remote_root))
                .mount(&ctx.server)
                .await;
            let (_, update) = ctx
                .catalog
                .create_table_with_credentials(&namespace, "table1", simple_create_table_options())
                .await?;
            if remote_root {
                assert!(matches!(update, TableStorageCredentialsUpdate::NoneIssued));
                continue;
            }
            let TableStorageCredentialsUpdate::Provided(routes) = update else {
                return Err(CatalogError::Internal(
                    "expected delegated credentials".into(),
                ));
            };
            assert!(routes.iter().any(|r| r.location == "s3://bucket/table"
                && matches!(r.credentials, ScopedStorageCredentials::Vended(_))));
            if status == 200 {
                assert!(routes.iter().any(|r| r.location == prefix
                    && matches!(r.credentials, ScopedStorageCredentials::DefaultStore) == signing));
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn create_table_allows_configured_storage_when_optional_vending_fails() {
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        for reload in [false, true] {
            for (status, kind) in [
                (403, "ForbiddenException"),
                (500, "ServerErrorException"),
                (404, "NoSuchTableException"),
            ] {
                let ctx =
                    TestContext::new_with_vended_credentials(Some("rest"), HashMap::new(), true)
                        .await;
                let mut response = create_table_response_with_access_session_hints();
                response["config"] = serde_json::json!({});
                response["storage-credentials"] = serde_json::json!([]);
                ctx.mock_post_json(&ctx.path("/namespaces/db1/tables"), response)
                    .await;
                let credentials = ctx.path("/namespaces/db1/tables/table1/credentials");
                let endpoint = if reload {
                    ctx.mock_get_json(&credentials, serde_json::json!({"storage-credentials": []}))
                        .await;
                    ctx.path("/namespaces/db1/tables/table1")
                } else {
                    credentials
                };
                Mock::given(method("GET"))
                    .and(path(endpoint))
                    .respond_with(
                        ResponseTemplate::new(status).set_body_json(serde_json::json!({
                            "error": {"code": status, "type": kind, "message": "unavailable"}
                        })),
                    )
                    .expect(1)
                    .mount(&ctx.server)
                    .await;
                let result = ctx
                    .catalog
                    .create_table_with_credentials(
                        &namespace,
                        "table1",
                        simple_create_table_options(),
                    )
                    .await;
                if status == 404 {
                    assert!(matches!(
                        result,
                        Err(CatalogError::NotFound(CatalogObject::Table, _))
                    ));
                } else {
                    assert!(matches!(
                        result,
                        Ok((_, TableStorageCredentialsUpdate::NoneIssued))
                    ));
                }
            }
        }
    }

    #[tokio::test]
    async fn create_table_rejects_reloaded_credentials_for_a_different_table() {
        let ctx =
            TestContext::new_with_vended_credentials(Some("rest"), HashMap::new(), true).await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let mut response = create_table_response_with_access_session_hints();
        response["config"] = serde_json::json!({});
        response["storage-credentials"] = serde_json::json!([]);
        ctx.mock_post_json(&ctx.path("/namespaces/db1/tables"), response)
            .await;
        ctx.mock_get_json(
            &ctx.path("/namespaces/db1/tables/table1/credentials"),
            serde_json::json!({"storage-credentials": []}),
        )
        .await;
        let mut replacement = create_table_response_with_access_session_hints();
        replacement["metadata"]["table-uuid"] =
            serde_json::json!("11111111-2222-3333-4444-555555555555");
        ctx.mock_get_json(&ctx.path("/namespaces/db1/tables/table1"), replacement)
            .await;
        assert!(matches!(
            ctx.catalog
                .create_table_with_credentials(&namespace, "table1", simple_create_table_options())
                .await,
            Err(CatalogError::StaleMetadata(_))
        ));
    }

    #[tokio::test]
    async fn create_table_skips_credential_fetch_when_remote_signing_is_enabled() {
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        for (catalog_signing, table_signing, expect_fetch) in [
            ("false", Some("true"), false),
            ("true", None, false),
            ("true", Some("false"), true),
        ] {
            let key = crate::credentials::S3_REMOTE_SIGNING_ENABLED_KEY;
            let properties = HashMap::from([(key.to_string(), catalog_signing.to_string())]);
            let ctx =
                TestContext::new_with_vended_credentials(Some("rest"), properties, true).await;
            let mut response = create_table_response_with_access_session_hints();
            response["config"] = serde_json::json!({});
            if let Some(value) = table_signing {
                response["config"][key] = serde_json::json!(value);
            }
            response
                .as_object_mut()
                .unwrap()
                .remove("storage-credentials");
            ctx.mock_post_json(&ctx.path("/namespaces/db1/tables"), response)
                .await;
            let entries = create_table_response_with_access_session_hints();
            Mock::given(method("GET"))
                .and(path(ctx.path("/namespaces/db1/tables/table1/credentials")))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "storage-credentials": entries["storage-credentials"]
                })))
                .expect(if expect_fetch { 2 } else { 0 })
                .mount(&ctx.server)
                .await;
            let (_, update) = ctx
                .catalog
                .create_table_with_credentials(&namespace, "table1", simple_create_table_options())
                .await
                .unwrap();
            if expect_fetch {
                assert!(matches!(update, TableStorageCredentialsUpdate::Provided(_)));
                let issued = ctx
                    .catalog
                    .get_table_storage_credentials(
                        &namespace,
                        "table1",
                        TableStorageCredentialsRequest {
                            format: LakehouseFormat::Iceberg,
                            table_id: None,
                            location: "s3://bucket/table".into(),
                            access: sail_common_datafusion::catalog::StorageAccess::ReadWrite,
                            staging_table_id: None,
                        },
                    )
                    .await
                    .unwrap();
                assert!(matches!(
                    issued,
                    Some(TableStorageCredentials {
                        credential: StorageCredential::S3 { .. },
                        ..
                    })
                ));
            } else {
                assert!(matches!(update, TableStorageCredentialsUpdate::NoneIssued));
            }
        }
    }

    #[tokio::test]
    async fn create_plan_does_not_inherit_another_tables_endpoint() {
        let ctx = TestContext::new(Some("test")).await;
        let ns = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let mut response = create_table_response_with_access_session_hints();
        response["config"] = serde_json::json!({"s3.endpoint":"http://127.0.0.1:9000"});
        ctx.mock_post_json(&ctx.path("/namespaces/db1/tables"), response)
            .await;
        ctx.catalog
            .create_table(&ns, "first", simple_create_table_options())
            .await
            .unwrap();

        let mut options = simple_create_table_options();
        options.is_write_precondition = false;
        options.is_external = true;
        options.columns.clear();
        options.location = Some("s3://other-bucket/table".into());
        let plan = ctx
            .catalog
            .plan_lakehouse_create(
                &ns,
                "other",
                LakehouseCreateRequest {
                    catalog_table: vec!["test".into(), "db1".into(), "other".into()],
                    options,
                },
            )
            .await
            .unwrap();
        assert!(!plan.table.initial_credentials.has_credentials());
    }

    #[tokio::test]
    async fn create_table_validates_nested_field_ids_before_writing() {
        for is_write_precondition in [false, true] {
            let ctx = TestContext::new(Some("test")).await;
            let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
            let mut response = create_table_response_with_access_session_hints();
            response["metadata"]["schemas"][0]["fields"][0]["type"] = serde_json::json!({
                "type": "list",
                "element-id": 99,
                "element": "string",
                "element-required": true
            });
            ctx.mock_post_json(&ctx.path("/namespaces/db1/tables"), response)
                .await;
            let mut options = simple_create_table_options();
            options.is_write_precondition = is_write_precondition;
            options.columns[0].data_type =
                DataType::List(Arc::new(Field::new("element", DataType::Utf8, false)));

            let result = ctx
                .catalog
                .create_table(&namespace, "table1", options)
                .await;
            if is_write_precondition {
                let error = result.unwrap_err();
                assert!(matches!(error, CatalogError::UnsupportedCapability(_)));
                assert!(
                    error
                        .to_string()
                        .contains("changed the schema or field IDs")
                );
            } else {
                assert!(result.is_ok());
            }
        }
    }

    #[tokio::test]
    async fn create_table_rejects_server_side_scan_planning() {
        let ctx = TestContext::new(Some("test")).await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();

        ctx.mock_post_json(
            &ctx.path("/namespaces/db1/tables"),
            create_table_response_with_server_side_scan_planning(),
        )
        .await;

        let err = ctx
            .catalog
            .create_table(&namespace, "table1", simple_create_table_options())
            .await
            .unwrap_err();

        assert!(matches!(err, CatalogError::UnsupportedCapability(_)));
        assert!(err.to_string().contains("server-side scan planning"));
    }

    #[tokio::test]
    async fn metadata_only_create_table_allows_server_side_scan_planning() {
        let ctx = TestContext::new(Some("test")).await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();

        ctx.mock_post_json(
            &ctx.path("/namespaces/db1/tables"),
            create_table_response_with_server_side_scan_planning(),
        )
        .await;

        let mut options = simple_create_table_options();
        options.is_write_precondition = false;
        let status = ctx
            .catalog
            .create_table(&namespace, "table1", options)
            .await
            .unwrap();

        assert_eq!(status.name, "table1");
    }

    #[tokio::test]
    async fn begin_table_access_preserves_rest_session_hints_without_secret_values() {
        let ctx = TestContext::new(Some("test")).await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();

        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/db1/tables/table1")))
            .and(|request: &Request| !request.headers.contains_key("X-Iceberg-Access-Delegation"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "metadata-location": "s3://bucket/table/metadata/v1.metadata.json",
                "metadata": {
                    "format-version": 2,
                    "table-uuid": "12345678-1234-1234-1234-123456789012",
                    "location": "s3://bucket/table",
                    "current-schema-id": 0,
                    "schemas": [
                        {
                            "type": "struct",
                            "schema-id": 0,
                            "fields": [
                                {
                                    "id": 1,
                                    "name": "id",
                                    "required": true,
                                    "type": "long"
                                }
                            ]
                        }
                    ]
                },
                "config": {
                    "scan-planning-mode": "server",
                    "token": "session-token-secret",
                    "s3.remote-signing-enabled": "true"
                },
                "storage-credentials": [
                    {
                        "prefix": "s3://credential-bucket/private-prefix",
                        "config": {
                            "s3.access-key-id": "AKIA-SECRET",
                            "s3.secret-access-key": "storage-secret"
                        }
                    }
                ]
            })))
            .expect(1)
            .mount(&ctx.server)
            .await;

        let session = ctx
            .catalog
            .begin_table_access(&namespace, "table1", table_read_access_request())
            .await
            .unwrap();

        assert_eq!(session.context.scan, ScanAuthority::IcebergRestServerSide);
        let rest_session = session.context.rest_session.as_ref().unwrap();
        assert_eq!(rest_session.scan_planning_mode.as_deref(), Some("server"));
        assert_eq!(rest_session.storage_credential_count, 1);
        assert!(rest_session.remote_signing_enabled);
        assert_eq!(
            session.reference.fingerprint,
            session.context.access_session.as_ref().unwrap().fingerprint
        );
        assert_eq!(session.reference.fingerprint, rest_session.fingerprint);

        let serialized = serde_json::to_string(&session.context).unwrap();
        assert!(!serialized.contains("s3://bucket/table/metadata/v1.metadata.json"));
        assert!(!serialized.contains("s3://credential-bucket/private-prefix"));
        assert!(!serialized.contains("s3.remote-signing-enabled"));
        assert!(!serialized.contains("s3.access-key-id"));
        assert!(!serialized.contains("s3.secret-access-key"));
        assert!(!serialized.contains("token"));
        assert!(!serialized.contains("session-token-secret"));
        assert!(!serialized.contains("AKIA-SECRET"));
        assert!(!serialized.contains("storage-secret"));
    }

    #[tokio::test]
    async fn maintenance_reloads_access_hints_without_rejecting_configured_access() {
        use sail_catalog::lakehouse::ResolveLakehouseTableRequest;
        for hint in ["endpoint", "credentials", "signing"] {
            let ctx = TestContext::new(Some("test")).await;
            let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
            let mut initial = create_table_response_with_access_session_hints();
            initial
                .as_object_mut()
                .unwrap()
                .remove("storage-credentials");
            initial.as_object_mut().unwrap().remove("config");
            let mut refreshed = create_table_response_with_access_session_hints();
            if hint != "credentials" {
                refreshed
                    .as_object_mut()
                    .unwrap()
                    .remove("storage-credentials");
            }
            refreshed.as_object_mut().unwrap().remove("config");
            if hint == "endpoint" {
                refreshed["config"] = serde_json::json!({"s3.endpoint": "http://configured-store"});
            } else if hint == "signing" {
                refreshed["config"] = serde_json::json!({"s3.remote-signing-enabled": "true"});
            }
            Mock::given(method("GET"))
                .and(path(ctx.path("/namespaces/db1/tables/table1")))
                .respond_with(ResponseTemplate::new(200).set_body_json(initial))
                .up_to_n_times(1)
                .with_priority(1)
                .expect(1)
                .mount(&ctx.server)
                .await;
            Mock::given(method("GET"))
                .and(path(ctx.path("/namespaces/db1/tables/table1")))
                .respond_with(ResponseTemplate::new(200).set_body_json(refreshed))
                .with_priority(2)
                .expect(1)
                .mount(&ctx.server)
                .await;
            let request = ResolveLakehouseTableRequest {
                catalog_table: vec!["test".into(), "db1".into(), "table1".into()],
                operation: sail_common_datafusion::catalog::LakehouseOperation::Maintenance,
                requested_format: Some(sail_common_datafusion::catalog::LakehouseFormat::Iceberg),
                options: vec![],
            };
            ctx.catalog
                .get_lakehouse_table(&namespace, "table1", request.clone())
                .await
                .unwrap();
            let (_, resolved) = ctx
                .catalog
                .get_lakehouse_table(&namespace, "table1", request)
                .await
                .unwrap();
            assert_eq!(
                resolved.execution.commit,
                CommitAuthority::IcebergRestCommit
            );
            let session = resolved.execution.rest_session.as_ref().unwrap();
            assert_eq!(session.remote_signing_enabled, hint == "signing");
            assert_eq!(
                session.storage_credential_count,
                usize::from(hint == "credentials")
            );
            let serialized = serde_json::to_string(&resolved.execution).unwrap();
            assert!(!serialized.contains("storage-secret"));
            assert!(!serialized.contains("http://configured-store"));
        }
    }

    fn view_result() -> crate::r#gen::LoadViewResult {
        serde_json::from_value(serde_json::json!({
            "metadata-location": "s3://bucket/view/metadata/v1.json",
            "metadata": {
                "view-uuid": "87654321-4321-4321-4321-210987654321",
                "format-version": 1,
                "location": "s3://bucket/view",
                "current-version-id": 7,
                "versions": [{
                    "version-id": 7, "timestamp-ms": 1234567890000_i64, "schema-id": 4,
                    "summary": {}, "default-namespace": ["db1"],
                    "representations": [{"type": "sql", "sql": "SELECT 1 AS x", "dialect": "spark"}]
                }],
                "schemas": [{
                    "type": "struct", "schema-id": 4, "identifier-field-ids": [],
                    "fields": [{"id": 1, "name": "x", "type": "long", "required": true}]
                }],
                "properties": {"comment": "keep comment", "owner": "keep owner"},
                "version-log": [{"version-id": 7, "timestamp-ms": 1234567890000_i64}]
            }
        }))
        .unwrap()
    }

    fn view_options(definition: &str) -> CreateViewOptions {
        CreateViewOptions {
            resolution_context: None,
            columns: vec![CreateViewColumnOptions {
                type_metadata: vec![],
                query_name: None,
                name: "x".to_string(),
                data_type: DataType::Int64,
                nullable: false,
                comment: None,
            }],
            definition: definition.to_string(),
            replace: true,
            if_not_exists: false,
            comment: None,
            properties: vec![],
        }
    }

    async fn view_mutations(ctx: &TestContext) -> Vec<Request> {
        ctx.server
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .filter(|request| request.method != "GET")
            .collect()
    }

    fn view_commit(request: &Request) -> crate::r#gen::CommitViewRequest {
        assert_eq!(request.method, "POST");
        let commit: crate::r#gen::CommitViewRequest =
            serde_json::from_slice(&request.body).unwrap();
        assert!(commit.identifier.is_none());
        assert!(
            matches!(commit.requirements.as_deref(), Some([crate::r#gen::ViewRequirement::AssertViewUuid { uuid }])
            if uuid == "87654321-4321-4321-4321-210987654321")
        );
        commit
    }

    #[tokio::test]
    async fn test_replace_view_named_commit_preserves_identity_and_uses_response() {
        use crate::r#gen::ViewUpdate;
        for prefix in [None, Some("warehouse")] {
            let mut ctx = TestContext::new(Some("lake")).await;
            if let Some(prefix) = prefix {
                ctx.catalog
                    .options
                    .properties
                    .insert(REST_CATALOG_PROP_PREFIX.to_string(), prefix.to_string());
            }
            ctx.catalog.options.properties.insert(
                REST_CATALOG_PROP_NAMESPACE_SEPARATOR.to_string(),
                "-".to_string(),
            );
            let namespace =
                Namespace::try_from(vec!["db1".to_string(), "nested".to_string()]).unwrap();
            let url = format!(
                "/v1{}/namespaces/db1%2Dnested/views/view1",
                prefix.map(|s| format!("/{s}")).unwrap_or_default()
            );
            let original = view_result();
            let mut committed = original.clone();
            committed.metadata_location = "s3://bucket/view/metadata/v2.json".to_string();
            let mut version = committed.metadata.versions[0].clone();
            version.version_id = 8;
            version.default_namespace =
                Box::new(vec!["db1".to_string(), "nested".to_string()].into());
            version.representations =
                vec![crate::r#gen::ViewRepresentation::SqlViewRepresentation(
                    Box::new(crate::r#gen::SqlViewRepresentation {
                        r#type: "sql".to_string(),
                        sql: "SELECT 2 AS x".to_string(),
                        dialect: "spark".to_string(),
                    }),
                )];
            committed.metadata.versions.push(version);
            committed.metadata.current_version_id = 8;
            ctx.mock_get_json(&url, serde_json::to_value(original).unwrap())
                .await;
            Mock::given(method("POST"))
                .and(path(&url))
                .respond_with(ResponseTemplate::new(200).set_body_json(&committed))
                .expect(1)
                .mount(&ctx.server)
                .await;
            let status = ctx
                .catalog
                .create_view(&namespace, "view1", view_options("SELECT 2 AS x"))
                .await
                .unwrap();
            let TableKind::View {
                definition,
                comment,
                properties,
                ..
            } = status.kind
            else {
                panic!("expected view")
            };
            assert_eq!(definition, "SELECT 2 AS x");
            assert_eq!(comment.as_deref(), Some("keep comment"));
            assert!(properties.contains(&(
                METADATA_LOCATION_KEY.to_string(),
                committed.metadata_location
            )));
            assert!(properties.contains(&("owner".to_string(), "keep owner".to_string())));
            let mutations = view_mutations(&ctx).await;
            assert_eq!(mutations.len(), 1);
            assert_eq!(mutations[0].url.path(), url);
            let commit = view_commit(&mutations[0]);
            let [
                ViewUpdate::AddViewVersion { view_version },
                ViewUpdate::SetCurrentViewVersion { view_version_id },
            ] = commit.updates.as_slice()
            else {
                panic!("unexpected updates: {:?}", commit.updates)
            };
            assert_eq!(view_version.version_id, 8);
            assert_eq!(view_version.schema_id, 4);
            assert_eq!(view_version.default_namespace.0, ["db1", "nested"]);
            assert!(view_version.default_catalog.is_none());
            assert_eq!(*view_version_id, -1);
        }
    }

    #[tokio::test]
    async fn test_create_or_replace_view_missing_and_if_not_exists_precedence() {
        for exists in [false, true] {
            for if_not_exists in [false, true] {
                let ctx = TestContext::new(None).await;
                let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
                let result = view_result();
                Mock::given(method("GET"))
                    .and(path(ctx.path("/namespaces/db1/views/view1")))
                    .respond_with(if exists {
                        ResponseTemplate::new(200).set_body_json(&result)
                    } else {
                        ResponseTemplate::new(404)
                    })
                    .expect(1)
                    .mount(&ctx.server)
                    .await;
                let endpoint = if exists {
                    "/namespaces/db1/views/view1"
                } else {
                    "/namespaces/db1/views"
                };
                Mock::given(method("POST"))
                    .and(path(ctx.path(endpoint)))
                    .respond_with(ResponseTemplate::new(200).set_body_json(&result))
                    .expect(if exists && if_not_exists { 0 } else { 1 })
                    .mount(&ctx.server)
                    .await;
                let mut options = view_options("SELECT 2 AS x");
                options.if_not_exists = if_not_exists;
                ctx.catalog
                    .create_view(&namespace, "view1", options)
                    .await
                    .unwrap();
                let mutations = view_mutations(&ctx).await;
                assert_eq!(mutations.len(), usize::from(!(exists && if_not_exists)));
                if !exists {
                    let create: crate::r#gen::CreateViewRequest =
                        serde_json::from_slice(&mutations[0].body).unwrap();
                    assert_eq!(create.name, "view1");
                    assert_eq!(create.view_version.version_id, 1);
                    assert_eq!(create.view_version.schema_id, -1);
                }
            }
        }
    }

    #[tokio::test]
    async fn test_replace_view_load_errors_never_create() {
        for status in [400, 401, 403, 405, 429, 500, 501] {
            let ctx = TestContext::new(None).await;
            Mock::given(method("GET"))
                .and(path(ctx.path("/namespaces/db1/views/view1")))
                .respond_with(ResponseTemplate::new(status))
                .expect(if status == 401 { 2 } else { 1 })
                .mount(&ctx.server)
                .await;
            let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
            let error = ctx
                .catalog
                .create_view(&namespace, "view1", view_options("SELECT 2 AS x"))
                .await
                .unwrap_err();
            match status {
                401 => assert!(matches!(error, CatalogError::Unauthorized(_))),
                403 => assert!(matches!(error, CatalogError::Forbidden(_))),
                405 | 501 => assert!(matches!(error, CatalogError::NotSupported(_))),
                429 => assert!(matches!(error, CatalogError::RateLimited(_))),
                _ => assert!(matches!(error, CatalogError::External(_))),
            }
            assert!(view_mutations(&ctx).await.is_empty());
        }
    }

    #[tokio::test]
    async fn test_replace_view_reuses_current_and_historical_versions() {
        use crate::r#gen::ViewUpdate;
        for historical in [false, true] {
            let ctx = TestContext::new(None).await;
            let mut result = view_result();
            if historical {
                let mut current = result.metadata.versions[0].clone();
                current.version_id = 12;
                current
                    .summary
                    .insert("engine".to_string(), "different".to_string());
                result.metadata.versions.push(current);
                result.metadata.current_version_id = 12;
            }
            ctx.mock_get_json(
                &ctx.path("/namespaces/db1/views/view1"),
                serde_json::to_value(&result).unwrap(),
            )
            .await;
            ctx.mock_post_json(
                &ctx.path("/namespaces/db1/views/view1"),
                serde_json::to_value(result).unwrap(),
            )
            .await;
            let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
            ctx.catalog
                .create_view(&namespace, "view1", view_options("SELECT 1 AS x"))
                .await
                .unwrap();
            let mutations = view_mutations(&ctx).await;
            assert_eq!(mutations.len(), 1);
            let commit = view_commit(&mutations[0]);
            assert!(matches!(
                commit.updates.as_slice(),
                [ViewUpdate::SetCurrentViewVersion { view_version_id: 7 }]
            ));
        }
    }

    fn decimal_view_schemas(primitive: &str) -> Vec<crate::r#gen::Schema> {
        [
            serde_json::json!(primitive),
            serde_json::json!({"type": "struct", "fields": [
                {"id": 2, "name": "amount", "required": true, "type": primitive}
            ]}),
            serde_json::json!({"type": "list", "element-id": 2, "element-required": false,
                "element": primitive}),
            serde_json::json!({"type": "map", "key-id": 2, "key": primitive,
                "value-id": 3, "value-required": false, "value": primitive}),
            serde_json::json!({"type": "struct", "fields": [
                {"id": 2, "name": "items", "required": true, "type": {
                    "type": "list", "element-id": 3, "element-required": false, "element": {
                        "type": "map", "key-id": 4, "key": "string", "value-id": 5,
                        "value-required": false, "value": primitive
                    }
                }}
            ]}),
        ]
        .into_iter()
        .map(|data_type| {
            let mut schema = view_result().metadata.schemas[0].clone();
            *schema.fields[0].r#type = serde_json::from_value(data_type).unwrap();
            schema
        })
        .collect()
    }

    #[test]
    fn test_view_schema_key_normalizes_decimal_types_only() {
        for spelling in ["decimal(10, 2)", "decimal( 10 , 2 )", "DECIMAL(10,2)"] {
            for (canonical, mut equivalent) in decimal_view_schemas("decimal(10,2)")
                .into_iter()
                .zip(decimal_view_schemas(spelling))
            {
                equivalent.schema_id = Some(19);
                equivalent.identifier_field_ids = None;
                assert_eq!(
                    view_schema_key(&canonical).unwrap(),
                    view_schema_key(&equivalent).unwrap()
                );
            }
        }
        // Do not let a permissive primitive parser turn malformed types into valid ones.
        for spelling in [
            "decimal(11,2)",
            "decimal(10,3)",
            "decimal(1 0,2)",
            "decimal(10,2",
            "decimal(decimal(10,2))",
            "decimal(10,2))",
            "decimal(10,2,3)",
            "decimal(+10,2)",
            "decimal(0,0)",
            "decimal(39,2)",
            "decimal(10,11)",
            "decimal(4294967296,2)",
            "future-type(10, 2)",
        ] {
            for (canonical, different) in decimal_view_schemas("decimal(10,2)")
                .into_iter()
                .zip(decimal_view_schemas(spelling))
            {
                assert_ne!(
                    view_schema_key(&canonical).unwrap(),
                    view_schema_key(&different).unwrap()
                );
                let mut unchanged = different.clone();
                unchanged.schema_id = None;
                assert_eq!(
                    view_schema_key(&different).unwrap(),
                    serde_json::to_value(unchanged).unwrap()
                );
            }
        }
        for spelling in [
            "decimal(0, 0)",
            "decimal(39, 2)",
            "decimal(10, 11)",
            "geometry(bad, extra)",
        ] {
            let schema = decimal_view_schemas(spelling).remove(0);
            assert_eq!(
                view_schema_key(&schema).unwrap()["fields"][0]["type"],
                spelling
            );
        }
    }

    #[test]
    fn test_view_schema_key_preserves_field_metadata() {
        let schema: crate::r#gen::Schema = serde_json::from_value(serde_json::json!({
            "type": "struct", "schema-id": 4, "identifier-field-ids": [2, 1],
            "fields": [{"id": 1, "name": "decimal(10, 2)", "required": true,
                "type": "decimal(10, 2)", "doc": "decimal(10, 2)",
                "initial-default": "1.00", "write-default": "2.00"}]
        }))
        .unwrap();
        let key = view_schema_key(&schema).unwrap();
        let mut expected = serde_json::to_value(&schema).unwrap();
        expected.as_object_mut().unwrap().remove("schema-id");
        expected["identifier-field-ids"] = serde_json::json!([1, 2]);
        expected["fields"][0]["type"] = serde_json::json!("decimal(10,2)");
        assert_eq!(key, expected);
        for (attribute, value) in [
            ("id", serde_json::json!(2)),
            ("name", serde_json::json!("decimal(10,2)")),
            ("required", serde_json::json!(false)),
            ("doc", serde_json::json!("decimal(10,2)")),
            ("initial-default", serde_json::json!("3.00")),
            ("write-default", serde_json::json!("3.00")),
        ] {
            let mut changed = serde_json::to_value(&schema).unwrap();
            changed["fields"][0][attribute] = value;
            let changed = serde_json::from_value(changed).unwrap();
            assert_ne!(key, view_schema_key(&changed).unwrap(), "{attribute}");
        }
        let mut identifiers = schema.clone();
        identifiers.identifier_field_ids = Some(vec![1, 2, 1]);
        assert_eq!(key, view_schema_key(&identifiers).unwrap());
        identifiers.identifier_field_ids = Some(vec![1]);
        assert_ne!(key, view_schema_key(&identifiers).unwrap());

        for (index, attributes) in [
            (
                2,
                vec![
                    ("element-id", serde_json::json!(9)),
                    ("element-required", serde_json::json!(true)),
                ],
            ),
            (
                3,
                vec![
                    ("key-id", serde_json::json!(9)),
                    ("value-id", serde_json::json!(9)),
                    ("value-required", serde_json::json!(true)),
                    ("key", serde_json::json!("decimal(11,2)")),
                ],
            ),
        ] {
            let schema = decimal_view_schemas("decimal(10, 2)").remove(index);
            for (attribute, value) in attributes {
                let mut changed = serde_json::to_value(&schema).unwrap();
                changed["fields"][0]["type"][attribute] = value;
                let changed = serde_json::from_value(changed).unwrap();
                assert_ne!(
                    view_schema_key(&schema).unwrap(),
                    view_schema_key(&changed).unwrap(),
                    "{attribute}"
                );
            }
        }
    }

    #[test]
    fn test_replace_view_decimal_schema_updates() {
        use crate::r#gen::ViewUpdate;
        for (spelling, new_schema) in [
            ("decimal(10,2)", false),
            ("decimal(11,2)", true),
            ("decimal(10,3)", true),
        ] {
            for (existing, requested) in decimal_view_schemas("decimal(10, 2)")
                .into_iter()
                .zip(decimal_view_schemas(spelling))
            {
                let mut result = view_result();
                result.metadata.schemas = vec![existing];
                let mut version = result.metadata.versions[0].clone();
                version.representations = serde_json::from_value(serde_json::json!([
                    {"type": "sql", "dialect": "spark", "sql": "SELECT 2 AS x"}
                ]))
                .unwrap();
                let request = crate::r#gen::CreateViewRequest {
                    name: "view1".to_string(),
                    schema: Box::new(requested),
                    view_version: Box::new(version),
                    location: None,
                    properties: HashMap::new(),
                };
                let commit = replace_view_request(&result.metadata, request).unwrap();
                let updates = if new_schema {
                    let ViewUpdate::AddSchema { schema, .. } = &commit.updates[0] else {
                        panic!("changed decimal must add a schema")
                    };
                    assert_eq!(schema.schema_id, Some(5));
                    &commit.updates[1..]
                } else {
                    commit.updates.as_slice()
                };
                let [
                    ViewUpdate::AddViewVersion { view_version },
                    ViewUpdate::SetCurrentViewVersion { view_version_id },
                ] = updates
                else {
                    panic!("unexpected updates: {:?}", commit.updates)
                };
                assert_eq!(view_version.schema_id, if new_schema { -1 } else { 4 });
                assert_eq!(*view_version_id, -1);
            }
        }
    }

    #[tokio::test]
    async fn test_replace_view_nested_schema_and_property_deltas() {
        use crate::r#gen::ViewUpdate;
        let ctx = TestContext::new(None).await;
        let mut result = view_result();
        result
            .metadata
            .properties
            .as_mut()
            .unwrap()
            .insert("spark.query-column-names".to_string(), "old".to_string());
        let mut old_schema = result.metadata.schemas[0].clone();
        old_schema.schema_id = Some(19);
        old_schema.fields[0].name = "older".to_string();
        result.metadata.schemas.push(old_schema);
        let mut old_version = result.metadata.versions[0].clone();
        old_version.version_id = 25;
        old_version.schema_id = 19;
        result.metadata.versions.push(old_version);
        ctx.mock_get_json(
            &ctx.path("/namespaces/db1/views/view1"),
            serde_json::to_value(&result).unwrap(),
        )
        .await;
        ctx.mock_post_json(
            &ctx.path("/namespaces/db1/views/view1"),
            serde_json::to_value(result).unwrap(),
        )
        .await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let mut options = view_options("SELECT named_struct('items', array(2)) AS x");
        options.columns[0].data_type = DataType::Struct(
            vec![Arc::new(Field::new(
                "items",
                DataType::List(Arc::new(Field::new("element", DataType::Int32, true))),
                true,
            ))]
            .into(),
        );
        options.comment = Some("new comment".to_string());
        options.properties = vec![
            ("path".to_string(), "  s3://bucket/new  ".to_string()),
            ("owner".to_string(), "new owner".to_string()),
        ];
        ctx.catalog
            .create_view(&namespace, "view1", options)
            .await
            .unwrap();
        let mutations = view_mutations(&ctx).await;
        assert_eq!(mutations.len(), 1);
        let commit = view_commit(&mutations[0]);
        let [
            ViewUpdate::AddSchema {
                schema,
                last_column_id,
            },
            ViewUpdate::AddViewVersion { view_version },
            ViewUpdate::SetCurrentViewVersion { view_version_id },
            ViewUpdate::RemoveProperties { removals },
            ViewUpdate::SetProperties { updates },
            ViewUpdate::SetLocation { location },
        ] = commit.updates.as_slice()
        else {
            panic!("unexpected updates: {:?}", commit.updates)
        };
        assert_eq!(schema.schema_id, Some(20));
        assert!(last_column_id.is_none());
        assert_eq!(
            serde_json::to_value(&schema.fields).unwrap(),
            serde_json::json!([
                {"id": 1, "name": "x", "required": true, "type": {"type": "struct", "fields": [
                    {"id": 2, "name": "items", "required": false, "type": {"type": "list", "element-id": 3, "element": "int", "element-required": false}}
                ]}}
            ])
        );
        assert_eq!(view_version.version_id, 26);
        assert_eq!(view_version.schema_id, -1);
        assert_eq!(*view_version_id, -1);
        assert_eq!(removals, &["spark.query-column-names"]);
        assert_eq!(
            updates,
            &HashMap::from([
                ("path".to_string(), "  s3://bucket/new  ".to_string()),
                ("location".to_string(), "s3://bucket/new".to_string()),
                ("owner".to_string(), "new owner".to_string()),
                ("comment".to_string(), "new comment".to_string()),
            ])
        );
        assert_eq!(location, "s3://bucket/new");
    }

    #[tokio::test]
    async fn test_replace_view_dialect_loss_requires_effective_permission() {
        for (stored, supplied, allowed) in [
            (None, None, false),
            (Some("true"), None, true),
            (None, Some("true"), true),
            (Some("true"), Some("false"), false),
        ] {
            let ctx = TestContext::new(None).await;
            let mut result = view_result();
            result.metadata.versions[0].representations.push(
                crate::r#gen::ViewRepresentation::SqlViewRepresentation(Box::new(
                    crate::r#gen::SqlViewRepresentation {
                        r#type: "sql".to_string(),
                        sql: "SELECT 1 AS x".to_string(),
                        dialect: "trino".to_string(),
                    },
                )),
            );
            if let Some(stored) = stored {
                result.metadata.properties.as_mut().unwrap().insert(
                    "replace.drop-dialect.allowed".to_string(),
                    stored.to_string(),
                );
            }
            ctx.mock_get_json(
                &ctx.path("/namespaces/db1/views/view1"),
                serde_json::to_value(&result).unwrap(),
            )
            .await;
            ctx.mock_post_json(
                &ctx.path("/namespaces/db1/views/view1"),
                serde_json::to_value(result).unwrap(),
            )
            .await;
            let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
            let mut options = view_options("SELECT 2 AS x");
            if let Some(supplied) = supplied {
                options.properties.push((
                    "replace.drop-dialect.allowed".to_string(),
                    supplied.to_string(),
                ));
            }
            let result = ctx.catalog.create_view(&namespace, "view1", options).await;
            if allowed {
                result.unwrap();
            } else {
                assert!(matches!(result, Err(CatalogError::InvalidArgument(_))));
            }
            let mutations = view_mutations(&ctx).await;
            assert_eq!(mutations.len(), usize::from(allowed));
            if allowed {
                let commit = view_commit(&mutations[0]);
                let crate::r#gen::ViewUpdate::AddViewVersion { view_version } = &commit.updates[0]
                else {
                    panic!("expected version")
                };
                assert_eq!(view_version.representations.len(), 1);
            }
        }
    }

    #[tokio::test]
    async fn test_replace_view_id_overflow_rejected_before_commit() {
        for schema_overflow in [false, true] {
            let ctx = TestContext::new(None).await;
            let mut result = view_result();
            if schema_overflow {
                result.metadata.schemas[0].schema_id = Some(i32::MAX);
                result.metadata.versions[0].schema_id = i32::MAX;
            } else {
                result.metadata.versions[0].version_id = i32::MAX;
                result.metadata.current_version_id = i32::MAX;
            }
            ctx.mock_get_json(
                &ctx.path("/namespaces/db1/views/view1"),
                serde_json::to_value(result).unwrap(),
            )
            .await;
            let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
            let mut options = view_options("SELECT 'new' AS x");
            options.columns[0].data_type = DataType::Utf8;
            let error = ctx
                .catalog
                .create_view(&namespace, "view1", options)
                .await
                .unwrap_err();
            assert!(matches!(error, CatalogError::InvalidArgument(_)));
            assert!(view_mutations(&ctx).await.is_empty());
        }
    }

    #[tokio::test]
    async fn test_replace_view_commit_failures_do_not_retry_or_create() {
        for status in [400, 401, 403, 404, 405, 409, 429, 500, 501, 502, 503, 504] {
            let ctx = TestContext::new(None).await;
            ctx.mock_get_json(
                &ctx.path("/namespaces/db1/views/view1"),
                serde_json::to_value(view_result()).unwrap(),
            )
            .await;
            Mock::given(method("POST")).and(path(ctx.path("/namespaces/db1/views/view1")))
                .respond_with(ResponseTemplate::new(status).set_body_json(serde_json::json!({
                    "error": {"code": status, "type": if status == 400 { "ViewUuidMismatch" } else { "TestError" }, "message": "rejected"}
                })))
                .expect(if status == 401 { 2 } else { 1 }).mount(&ctx.server).await;
            let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
            let error = ctx
                .catalog
                .create_view(&namespace, "view1", view_options("SELECT 2 AS x"))
                .await
                .unwrap_err();
            match status {
                400 => assert!(matches!(error, CatalogError::CommitRejected(_))),
                401 => assert!(matches!(error, CatalogError::Unauthorized(_))),
                403 => assert!(matches!(error, CatalogError::Forbidden(_))),
                404 => assert!(matches!(
                    error,
                    CatalogError::NotFound(CatalogObject::View, _)
                )),
                405 | 501 => assert!(matches!(error, CatalogError::NotSupported(_))),
                409 => assert!(matches!(error, CatalogError::Conflict(_))),
                429 => assert!(matches!(error, CatalogError::RateLimited(_))),
                _ => assert!(matches!(error, CatalogError::CommitStateUnknown(_))),
            }
            let mutations = view_mutations(&ctx).await;
            assert_eq!(mutations.len(), if status == 401 { 2 } else { 1 });
            for request in mutations {
                view_commit(&request);
            }
        }
    }

    #[tokio::test]
    async fn test_replace_view_malformed_and_lost_success_are_unknown() {
        for failure in [
            "json",
            "conversion",
            "missing-version",
            "missing-schema",
            "timeout",
        ] {
            let mut ctx = TestContext::new(None).await;
            let original = view_result();
            ctx.mock_get_json(
                &ctx.path("/namespaces/db1/views/view1"),
                serde_json::to_value(&original).unwrap(),
            )
            .await;
            let mut response = serde_json::to_value(original).unwrap();
            match failure {
                "conversion" => {
                    response["metadata"]["schemas"][0]["fields"][0]["type"] =
                        serde_json::json!("not-an-iceberg-type")
                }
                "missing-version" => response["metadata"]["versions"] = serde_json::json!([]),
                "missing-schema" => response["metadata"]["schemas"] = serde_json::json!([]),
                _ => {}
            }
            let template = if failure == "json" {
                ResponseTemplate::new(200).set_body_string("{")
            } else if failure == "timeout" {
                ctx.catalog.http_client = reqwest::Client::builder()
                    .timeout(std::time::Duration::from_millis(100))
                    .build()
                    .unwrap();
                ResponseTemplate::new(200)
                    .set_body_json(response)
                    .set_delay(std::time::Duration::from_millis(500))
            } else {
                ResponseTemplate::new(200).set_body_json(response)
            };
            Mock::given(method("POST"))
                .and(path(ctx.path("/namespaces/db1/views/view1")))
                .respond_with(template)
                .expect(1)
                .mount(&ctx.server)
                .await;
            let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
            let error = ctx
                .catalog
                .create_view(&namespace, "view1", view_options("SELECT 2 AS x"))
                .await
                .unwrap_err();
            assert!(
                matches!(error, CatalogError::CommitStateUnknown(_)),
                "{failure}: {error:?}"
            );
            let mutations = view_mutations(&ctx).await;
            assert_eq!(mutations.len(), 1);
            view_commit(&mutations[0]);
        }
    }

    #[tokio::test]
    async fn only_onelake_retries_a_transient_malformed_table_lookup_once() {
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        for (onelake, message, recover, failures) in [
            (false, "Malformed request", false, 1),
            (true, "Other request error", false, 1),
            (true, "Malformed request", false, 2),
            (true, "Malformed request", true, 1),
        ] {
            let mut ctx = TestContext::new(Some("test")).await;
            if onelake {
                ctx.catalog = ctx.catalog.with_onelake_compatibility();
            }
            let lookup = || {
                Mock::given(method("GET"))
                    .and(path(ctx.path("/namespaces/db1/tables/table1")))
                    .and(header("X-Iceberg-Access-Delegation", "vended-credentials"))
            };
            let failure = ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": {"code": 400, "type": "BadRequestException", "message": message}
            }));
            lookup()
                .respond_with(failure)
                .up_to_n_times(failures)
                .with_priority(1)
                .expect(failures)
                .mount(&ctx.server)
                .await;
            if recover {
                lookup()
                    .respond_with(
                        ResponseTemplate::new(200)
                            .set_body_json(create_table_response_with_access_session_hints()),
                    )
                    .with_priority(2)
                    .expect(1)
                    .mount(&ctx.server)
                    .await;
            }
            let result = ctx
                .catalog
                .load_table_result(&namespace, "table1", Some("vended-credentials"))
                .await;
            if recover {
                result.unwrap();
            } else {
                assert!(
                    matches!(result, Err(CatalogError::External(text)) if text.contains(message))
                );
            }
        }
    }

    #[tokio::test]
    async fn get_lakehouse_table_and_begin_table_access_load_the_table_once() {
        let ctx = TestContext::new_with_properties(
            Some("test"),
            HashMap::from([(
                REST_CATALOG_PROP_ACCESS_DELEGATION.to_string(),
                "vended-credentials".to_string(),
            )]),
        )
        .await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();

        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/db1/tables/table1")))
            .and(header("X-Iceberg-Access-Delegation", "vended-credentials"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(create_table_response_with_access_session_hints()),
            )
            .expect(1)
            .mount(&ctx.server)
            .await;

        let (status, resolved) = ctx
            .catalog
            .get_lakehouse_table(
                &namespace,
                "table1",
                sail_catalog::lakehouse::ResolveLakehouseTableRequest {
                    catalog_table: vec!["test".into(), "db1".into(), "table1".into()],
                    operation: LakehouseOperation::Read,
                    requested_format: None,
                    options: vec![],
                },
            )
            .await
            .unwrap();
        assert_eq!(status.name, "table1");
        let rest_session = resolved.execution.rest_session.clone().unwrap();
        assert_eq!(rest_session.storage_credential_count, 1);

        let session = ctx
            .catalog
            .begin_table_access(
                &namespace,
                "table1",
                BeginTableAccessRequest {
                    context: resolved.execution,
                    purpose: TableAccessPurpose::DataRead,
                },
            )
            .await
            .unwrap();
        assert_eq!(session.context.rest_session, Some(rest_session.clone()));
        assert_eq!(session.reference.fingerprint, rest_session.fingerprint);
        assert_eq!(
            session.credential_scope.as_deref(),
            Some("iceberg-rest:db1.table1")
        );
    }

    fn iceberg_error_response(code: u16, error_type: &str) -> ResponseTemplate {
        ResponseTemplate::new(code).set_body_json(serde_json::json!({
            "error": {
                "message": error_type,
                "type": error_type,
                "code": code
            }
        }))
    }

    /// Creates a catalog with the access delegation header, for a server that rejects the
    /// header with 403 Forbidden and answers a table load without the header with `headerless`.
    async fn rejected_access_delegation_context(
        rejected: u64,
        headerless: ResponseTemplate,
    ) -> TestContext {
        let ctx = TestContext::new_with_properties(
            Some("test"),
            HashMap::from([(
                REST_CATALOG_PROP_ACCESS_DELEGATION.to_string(),
                "vended-credentials".to_string(),
            )]),
        )
        .await;
        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/db1/tables/table1")))
            .and(header("X-Iceberg-Access-Delegation", "vended-credentials"))
            .respond_with(iceberg_error_response(403, "ForbiddenException"))
            .expect(rejected)
            .mount(&ctx.server)
            .await;
        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/db1/tables/table1")))
            .and(|request: &Request| !request.headers.contains_key("X-Iceberg-Access-Delegation"))
            .respond_with(headerless)
            .expect(1)
            .mount(&ctx.server)
            .await;
        ctx
    }

    async fn get_read_lakehouse_table(
        ctx: &TestContext,
    ) -> CatalogResult<(TableStatus, sail_catalog::lakehouse::LakehouseResolvedTable)> {
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        ctx.catalog
            .get_lakehouse_table(
                &namespace,
                "table1",
                sail_catalog::lakehouse::ResolveLakehouseTableRequest {
                    catalog_table: vec!["test".into(), "db1".into(), "table1".into()],
                    operation: LakehouseOperation::Read,
                    requested_format: None,
                    options: vec![],
                },
            )
            .await
    }

    #[tokio::test]
    async fn get_lakehouse_table_reports_missing_table_when_access_delegation_is_rejected() {
        let ctx = rejected_access_delegation_context(
            1,
            iceberg_error_response(404, "NoSuchTableException"),
        )
        .await;
        let err = get_read_lakehouse_table(&ctx).await.unwrap_err();
        assert!(matches!(err, CatalogError::NotFound(_, _)), "{err:?}");
    }

    #[tokio::test]
    async fn begin_table_access_reports_rejected_access_delegation() {
        let ctx = rejected_access_delegation_context(
            2,
            ResponseTemplate::new(200)
                .set_body_json(create_table_response_with_access_session_hints()),
        )
        .await;
        let (status, resolved) = get_read_lakehouse_table(&ctx).await.unwrap();
        assert_eq!(status.name, "table1");
        assert_eq!(resolved.execution.rest_session, None);
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let err = ctx
            .catalog
            .begin_table_access(
                &namespace,
                "table1",
                BeginTableAccessRequest {
                    context: resolved.execution,
                    purpose: TableAccessPurpose::DataRead,
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(&err, CatalogError::Forbidden(message) if message.contains("403 Forbidden")),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn get_lakehouse_table_reports_rejected_access_delegation_on_other_errors() {
        let ctx =
            rejected_access_delegation_context(1, iceberg_error_response(500, "ServerError")).await;
        let err = get_read_lakehouse_table(&ctx).await.unwrap_err();
        assert!(
            matches!(&err, CatalogError::Forbidden(message) if message.contains("403 Forbidden")),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn begin_table_access_rejects_invalid_scan_planning_mode_from_table_lookup() {
        let ctx = TestContext::new(Some("test")).await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let mut response = create_table_response_with_access_session_hints();
        response["config"]["scan-planning-mode"] = serde_json::json!("unknown");

        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/db1/tables/table1")))
            .respond_with(ResponseTemplate::new(200).set_body_json(response))
            .expect(1)
            .mount(&ctx.server)
            .await;

        // The table lookup does not validate the scan planning mode.
        let (_, resolved) = ctx
            .catalog
            .get_lakehouse_table(
                &namespace,
                "table1",
                sail_catalog::lakehouse::ResolveLakehouseTableRequest {
                    catalog_table: vec!["test".into(), "db1".into(), "table1".into()],
                    operation: LakehouseOperation::Read,
                    requested_format: None,
                    options: vec![],
                },
            )
            .await
            .unwrap();
        let err = ctx
            .catalog
            .begin_table_access(
                &namespace,
                "table1",
                BeginTableAccessRequest {
                    context: resolved.execution,
                    purpose: TableAccessPurpose::DataRead,
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(&err, CatalogError::InvalidArgument(message)
                if message == "Invalid Iceberg REST scan-planning-mode: unknown"),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn begin_table_access_omits_access_delegation_header_when_disabled() {
        let ctx = TestContext::new_with_properties(
            Some("test"),
            HashMap::from([(
                REST_CATALOG_PROP_ACCESS_DELEGATION.to_string(),
                REST_ACCESS_DELEGATION_NONE.to_string(),
            )]),
        )
        .await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();

        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/db1/tables/table1")))
            .and(|request: &Request| !request.headers.contains_key("X-Iceberg-Access-Delegation"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "metadata-location": "s3://bucket/table/metadata/v1.metadata.json",
                "metadata": {
                    "format-version": 2,
                    "table-uuid": "12345678-1234-1234-1234-123456789012",
                    "location": "s3://bucket/table",
                    "current-schema-id": 0,
                    "schemas": [
                        {
                            "type": "struct",
                            "schema-id": 0,
                            "fields": [
                                {
                                    "id": 1,
                                    "name": "id",
                                    "required": true,
                                    "type": "long"
                                }
                            ]
                        }
                    ]
                }
            })))
            .expect(1)
            .mount(&ctx.server)
            .await;

        let session = ctx
            .catalog
            .begin_table_access(&namespace, "table1", table_read_access_request())
            .await
            .unwrap();

        assert_eq!(session.context.scan, ScanAuthority::ClientLakeSource);
    }

    async fn begin_table_access_with_access_delegation(
        access_delegation: &str,
        expected_header: Option<&str>,
    ) {
        let ctx = TestContext::new_with_properties(
            Some("test"),
            HashMap::from([(
                REST_CATALOG_PROP_ACCESS_DELEGATION.to_string(),
                access_delegation.to_string(),
            )]),
        )
        .await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let expected_header = expected_header.map(ToOwned::to_owned);

        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/db1/tables/table1")))
            .and(move |request: &Request| {
                request
                    .headers
                    .get("X-Iceberg-Access-Delegation")
                    .and_then(|value| value.to_str().ok())
                    == expected_header.as_deref()
            })
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(create_table_response_with_access_session_hints()),
            )
            .expect(1)
            .mount(&ctx.server)
            .await;

        ctx.catalog
            .begin_table_access(&namespace, "table1", table_read_access_request())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn begin_table_access_omits_access_delegation_header_when_blank() {
        for access_delegation in ["", "   "] {
            begin_table_access_with_access_delegation(access_delegation, None).await;
        }
    }

    #[tokio::test]
    async fn begin_table_access_sends_custom_access_delegation_header() {
        begin_table_access_with_access_delegation(
            "vended-credentials,remote-signing",
            Some("vended-credentials,remote-signing"),
        )
        .await;
    }

    async fn test_get_view_impl(name: Option<&str>) {
        let ctx = TestContext::new(name).await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();

        ctx.mock_get_json(
            &ctx.path("/namespaces/db1/views/view1"),
            serde_json::json!({
                "metadata-location": "s3://bucket/view/metadata/v1.metadata.json",
                "metadata": {
                    "view-uuid": "87654321-4321-4321-4321-210987654321",
                    "format-version": 1,
                    "location": "s3://bucket/view",
                    "current-version-id": 1,
                    "versions": [
                        {
                            "version-id": 1,
                            "timestamp-ms": 1234567890000_i64,
                            "schema-id": 0,
                            "summary": {
                                "operation": "create"
                            },
                            "representations": [
                                {
                                    "type": "sql",
                                    "sql": "SELECT id, data FROM table1 WHERE id > 100",
                                    "dialect": "spark"
                                }
                            ],
                            "default-namespace": ["db1"]
                        }
                    ],
                    "schemas": [
                        {
                            "type": "struct",
                            "schema-id": 0,
                            "fields": [
                                {
                                    "id": 1,
                                    "name": "id",
                                    "required": true,
                                    "type": "long"
                                },
                                {
                                    "id": 2,
                                    "name": "data",
                                    "required": false,
                                    "type": "string",
                                    "doc": "filtered data"
                                }
                            ]
                        }
                    ],
                    "properties": {
                        "comment": "test view",
                        "created_by": "test_user"
                    },
                    "version-log": [
                        {
                            "version-id": 1,
                            "timestamp-ms": 1234567890000_i64
                        }
                    ]
                }
            }),
        )
        .await;

        let result = ctx.catalog.get_view(&namespace, "view1").await.unwrap();

        assert_eq!(result.name, "view1");
        assert_eq!(result.catalog, Some(ctx.name));
        assert_eq!(result.database, vec!["db1".to_string()]);
        match result.kind {
            TableKind::View {
                definition,
                columns,
                comment,
                properties,
                ..
            } => {
                assert_eq!(definition, "SELECT id, data FROM table1 WHERE id > 100");

                assert_eq!(columns.len(), 2);
                assert_eq!(columns[0].name, "id");
                assert!(!columns[0].nullable);

                assert_eq!(columns[1].name, "data");
                assert!(columns[1].nullable);
                assert_eq!(columns[1].comment, Some("filtered data".to_string()));

                assert_eq!(comment, Some("test view".to_string()));
                assert!(
                    properties
                        .iter()
                        .any(|(k, v)| k == "comment" && v == "test view")
                );
                assert!(
                    properties
                        .iter()
                        .any(|(k, v)| k == "created_by" && v == "test_user")
                );
            }
            _ => panic!("Expected View kind"),
        }
    }

    #[tokio::test]
    async fn test_get_view() {
        test_get_view_impl(None).await;
        test_get_view_impl(Some("test")).await;
    }

    #[tokio::test]
    async fn test_get_view_unsupported_endpoint() {
        let ctx = TestContext::new(None).await;

        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/db1/views/view1")))
            .respond_with(ResponseTemplate::new(501))
            .mount(&ctx.server)
            .await;

        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let error = ctx.catalog.get_view(&namespace, "view1").await.unwrap_err();

        assert!(matches!(error, CatalogError::NotSupported(_)));
    }

    async fn test_create_database_impl(name: Option<&str>) {
        let ctx = TestContext::new(name).await;

        Mock::given(method("POST"))
            .and(path(ctx.path("/namespaces").as_str()))
            .and(wiremock::matchers::body_json(serde_json::json!({
                "namespace": ["db1"],
                "properties": {
                    "comment": "test database",
                    "location": "s3://bucket/db1",
                    "custom_prop": "custom_value"
                }
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "namespace": ["db1"],
                "properties": {
                    "comment": "test database",
                    "location": "s3://bucket/db1",
                    "custom_prop": "custom_value"
                }
            })))
            .expect(1)
            .mount(&ctx.server)
            .await;

        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let result = ctx
            .catalog
            .create_database(
                &namespace,
                CreateDatabaseOptions {
                    if_not_exists: false,
                    comment: Some("test database".to_string()),
                    location: Some("s3://bucket/db1".to_string()),
                    properties: vec![("custom_prop".to_string(), "custom_value".to_string())],
                },
            )
            .await;

        assert!(result.is_ok());
        let db = result.unwrap();
        assert_eq!(db.database, vec!["db1".to_string()]);
        assert_eq!(db.comment, Some("test database".to_string()));
        assert_eq!(db.location, Some("s3://bucket/db1".to_string()));
        assert!(
            db.properties
                .iter()
                .any(|(k, v)| k == "custom_prop" && v == "custom_value")
        );

        Mock::given(method("POST"))
            .and(path(ctx.path("/namespaces").as_str()))
            .and(wiremock::matchers::body_json(serde_json::json!({
                "namespace": ["db1"],
            })))
            .respond_with(ResponseTemplate::new(409).set_body_json(serde_json::json!({
                "error": {
                    "message": "Failed to create namespace: error in response: status code 409 Conflict",
                    "type": "NamespaceAlreadyExistsException",
                    "code": 409
                }
            })))
            .expect(1)
            .mount(&ctx.server)
            .await;

        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let result = ctx
            .catalog
            .create_database(
                &namespace,
                CreateDatabaseOptions {
                    if_not_exists: false,
                    comment: None,
                    location: None,
                    properties: vec![],
                },
            )
            .await;

        assert!(matches!(
            result,
            Err(CatalogError::AlreadyExists(CatalogObject::Namespace, ref name)) if name == "db1"
        ));

        Mock::given(method("POST"))
            .and(path(ctx.path("/namespaces").as_str()))
            .and(wiremock::matchers::body_json(serde_json::json!({
                "namespace": ["db1"],
                "properties": {
                    "comment": "should be ignored",
                    "location": "should be ignored"
                }
            })))
            .respond_with(ResponseTemplate::new(409).set_body_json(serde_json::json!({
                "error": {
                    "message": "error in response: status code 409 Conflict",
                    "type": "NamespaceAlreadyExistsException",
                    "code": 409
                }
            })))
            .expect(1)
            .mount(&ctx.server)
            .await;

        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/db1").as_str()))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
               "namespace": ["db1"],
               "properties": {
                   "comment": "test database",
                   "location": "s3://bucket/db1",
                   "custom_prop": "custom_value"
               }
            })))
            .expect(1)
            .mount(&ctx.server)
            .await;

        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let result = ctx
            .catalog
            .create_database(
                &namespace,
                CreateDatabaseOptions {
                    if_not_exists: true,
                    comment: Some("should be ignored".to_string()),
                    location: Some("should be ignored".to_string()),
                    properties: vec![],
                },
            )
            .await;

        assert!(result.is_ok());
        let db = result.unwrap();
        assert_eq!(db.database, vec!["db1".to_string()]);
        assert_eq!(db.comment, Some("test database".to_string()));
        assert_eq!(db.location, Some("s3://bucket/db1".to_string()));
        assert!(
            db.properties
                .iter()
                .any(|(k, v)| k == "custom_prop" && v == "custom_value")
        );
    }

    #[tokio::test]
    async fn test_create_database() {
        test_create_database_impl(None).await;
        test_create_database_impl(Some("test")).await;
    }

    async fn test_get_database_impl(name: Option<&str>) {
        let ctx = TestContext::new(name).await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();

        ctx.mock_get_json(
            &ctx.path("/namespaces/db1"),
            serde_json::json!({
                "namespace": ["db1"],
                "properties": {
                    "comment": "test database",
                    "location": "s3://bucket/db1",
                    "owner": "alice",
                    "custom_prop": "custom_value"
                }
            }),
        )
        .await;

        let result = ctx.catalog.get_database(&namespace).await.unwrap();

        assert_eq!(result.database, vec!["db1".to_string()]);
        assert_eq!(result.comment, Some("test database".to_string()));
        assert_eq!(result.location, Some("s3://bucket/db1".to_string()));
        assert!(
            result
                .properties
                .iter()
                .any(|(k, v)| k == "comment" && v == "test database")
        );
        assert!(
            result
                .properties
                .iter()
                .any(|(k, v)| k == "location" && v == "s3://bucket/db1")
        );
        assert!(
            result
                .properties
                .iter()
                .any(|(k, v)| k == "owner" && v == "alice")
        );
        assert!(
            result
                .properties
                .iter()
                .any(|(k, v)| k == "custom_prop" && v == "custom_value")
        );

        ctx.mock_get_json(
            &ctx.path("/namespaces/db2"),
            serde_json::json!({
                "namespace": ["db2"],
                "properties": {}
            }),
        )
        .await;

        let namespace = Namespace::try_from(vec!["db2".to_string()]).unwrap();
        let result = ctx.catalog.get_database(&namespace).await.unwrap();

        assert_eq!(result.database, vec!["db2".to_string()]);
        assert_eq!(result.comment, None);
        assert_eq!(result.location, None);
        assert_eq!(result.properties.len(), 0);

        ctx.mock_get_json(
            &ctx.path("/namespaces/db3"),
            serde_json::json!({
                "namespace": ["db3"],
                "properties": {
                    "COMMENT": "case insensitive",
                    "LOCATION": "s3://bucket/db3"
                }
            }),
        )
        .await;

        let namespace = Namespace::try_from(vec!["db3".to_string()]).unwrap();
        let result = ctx.catalog.get_database(&namespace).await.unwrap();

        assert_eq!(result.database, vec!["db3".to_string()]);
        assert_eq!(result.comment, Some("case insensitive".to_string()));
        assert_eq!(result.location, Some("s3://bucket/db3".to_string()));
    }

    #[tokio::test]
    async fn test_get_database() {
        test_get_database_impl(None).await;
        test_get_database_impl(Some("test")).await;
    }

    #[tokio::test]
    async fn commit_reports_unknown_state_without_retrying() {
        for status in [200, 500, 502, 503, 504] {
            for json_body in [false, true] {
                let ctx = TestContext::new(Some("test")).await;
                let response = ResponseTemplate::new(status);
                let response = if json_body {
                    response.set_body_json(serde_json::json!({
                        "error": {"code": status, "type": "ServerError", "message": "uncertain"}
                    }))
                } else {
                    response.set_body_string("invalid response body")
                };
                Mock::given(method("POST"))
                    .and(path(ctx.path("/namespaces/db1/tables/table1")))
                    .respond_with(response)
                    .expect(1)
                    .mount(&ctx.server)
                    .await;

                assert!(
                    matches!(
                        ctx.commit_table().await.unwrap(),
                        LakehouseCommitOutcome::StateUnknown { .. }
                    ),
                    "status {status}, JSON body {json_body}"
                );
            }
        }
    }

    #[tokio::test]
    async fn commit_preserves_definite_failures() {
        for status in [400, 401, 403, 404, 409, 422, 429, 501] {
            let ctx = TestContext::new(Some("test")).await;
            Mock::given(method("POST"))
                .and(path(ctx.path("/namespaces/db1/tables/table1")))
                .respond_with(ResponseTemplate::new(status).set_body_string("rejected"))
                .expect(if status == 401 { 2 } else { 1 })
                .mount(&ctx.server)
                .await;

            let error = ctx.commit_table().await.unwrap_err();
            assert!(matches!(
                (status, error),
                (401, CatalogError::Unauthorized(_))
                    | (403, CatalogError::Forbidden(_))
                    | (404, CatalogError::NotFound(CatalogObject::Table, _))
                    | (409, CatalogError::Conflict(_))
                    | (429, CatalogError::RateLimited(_))
                    | (400 | 422, CatalogError::CommitRejected(_))
                    | (501, CatalogError::External(_))
            ));
        }
    }

    #[tokio::test]
    async fn commit_response_timeout_is_unknown() {
        let mut ctx = TestContext::new(Some("test")).await;
        ctx.catalog.resolved_catalog_config().await.unwrap();
        ctx.catalog.http_client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_millis(100))
            .build()
            .unwrap();
        Mock::given(method("POST"))
            .and(path(ctx.path("/namespaces/db1/tables/table1")))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(create_table_response_with_access_session_hints())
                    .set_delay(std::time::Duration::from_secs(1)),
            )
            .expect(1)
            .mount(&ctx.server)
            .await;

        assert!(matches!(
            ctx.commit_table().await.unwrap(),
            LakehouseCommitOutcome::StateUnknown { .. }
        ));
    }

    #[tokio::test]
    async fn commit_connection_failure_is_definite() {
        let mut ctx = TestContext::new(Some("test")).await;
        ctx.catalog.resolved_catalog_config().await.unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        ctx.catalog.http_client = reqwest::Client::builder()
            .proxy(reqwest::Proxy::all(format!("http://{address}")).unwrap())
            .build()
            .unwrap();

        assert!(matches!(
            ctx.commit_table().await,
            Err(CatalogError::External(_))
        ));
    }

    #[tokio::test]
    async fn commit_valid_response_is_committed() {
        let ctx = TestContext::new(Some("test")).await;
        ctx.mock_post_json(
            &ctx.path("/namespaces/db1/tables/table1"),
            create_table_response_with_access_session_hints(),
        )
        .await;
        assert!(matches!(
            ctx.commit_table().await.unwrap(),
            LakehouseCommitOutcome::Committed {
                payload: Some(_),
                ..
            }
        ));
    }

    fn error_with_status(status: reqwest::StatusCode) -> ApiError<()> {
        ApiError::Unknown(Box::new(crate::r#gen::ErrorResponse {
            inner: (),
            status,
            headers: reqwest::header::HeaderMap::new(),
            body: String::new(),
            error_type: None,
            message: None,
            suppress_details: false,
        }))
    }

    #[tokio::test]
    async fn bootstrap_config_recovers_when_token_rotates_before_response() {
        let dir = TempDir::new().unwrap();
        let token_path = dir.path().join("token");
        std::fs::write(&token_path, "token-a").unwrap();

        let server = MockServer::start().await;
        let rotate_path = token_path.clone();
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .and(header("authorization", "Bearer token-a"))
            .respond_with(move |_req: &Request| {
                std::fs::write(&rotate_path, "token-b").unwrap();
                ResponseTemplate::new(401).set_body_json(serde_json::json!({
                    "error": {
                        "message": "token expired",
                        "type": "NotAuthorizedException",
                        "code": 401
                    }
                }))
            })
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .and(header("authorization", "Bearer token-b"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "overrides": { "warehouse": "s3://iceberg-catalog" },
                "defaults": {}
            })))
            .expect(1)
            .mount(&server)
            .await;

        let properties = HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.uri())]);
        let catalog = IcebergRestCatalogProvider::new(
            String::new(),
            IcebergRestCatalogOptions {
                credentials: Arc::new(FileCatalogCredentials::new(&token_path)),
                properties,
                sigv4: None,
                vended_credentials: false,
            },
        )
        .unwrap();

        let config = catalog.resolved_catalog_config().await.unwrap();
        assert_eq!(config.warehouse().as_deref(), Some("s3://iceberg-catalog"));
        assert_eq!(std::fs::read_to_string(&token_path).unwrap(), "token-b");
    }

    #[tokio::test]
    async fn basic_credentials_send_a_basic_authorization_header() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .and(header("authorization", "Basic dXNlcjpwYXNz"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "overrides": { "warehouse": "s3://iceberg-catalog" },
                "defaults": {}
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/namespaces/db1"))
            .and(header("authorization", "Basic dXNlcjpwYXNz"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "namespace": ["db1"],
                "properties": {}
            })))
            .expect(1)
            .mount(&server)
            .await;

        let properties = HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.uri())]);
        let catalog = IcebergRestCatalogProvider::new(
            String::new(),
            IcebergRestCatalogOptions {
                credentials: Arc::new(BasicCatalogCredentials::new("user", "pass")),
                properties,
                sigv4: None,
                vended_credentials: false,
            },
        )
        .unwrap();

        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let result = catalog.get_database(&namespace).await.unwrap();
        assert_eq!(result.database, vec!["db1".to_string()]);
    }

    #[tokio::test]
    async fn sigv4_signs_bootstrap_and_catalog_requests() {
        let sigv4 = SigV4Options {
            region: Some("eu-west-1".to_string()),
            service: "s3tables".to_string(),
        };
        let server = MockServer::start().await;
        signed("GET", "/v1/config", &sigv4)
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "overrides": { "warehouse": "s3://iceberg-catalog" },
                "defaults": {}
            })))
            .expect(1)
            .mount(&server)
            .await;
        signed("GET", "/v1/namespaces/db1", &sigv4)
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "namespace": ["db1"],
                "properties": {}
            })))
            .expect(1)
            .mount(&server)
            .await;

        let properties = HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.uri())]);
        let catalog = IcebergRestCatalogProvider::new(
            String::new(),
            IcebergRestCatalogOptions {
                credentials: Arc::new(EmptyCatalogCredentials),
                properties,
                sigv4: Some(sigv4.clone()),
                vended_credentials: false,
            },
        )
        .unwrap();
        catalog
            .sigv4_state
            .get_or_init(|| test_new_sigv4_state(sigv4))
            .await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let result = catalog.get_database(&namespace).await.unwrap();
        assert_eq!(result.database, vec!["db1".to_string()]);
    }

    #[tokio::test]
    async fn sigv4_moves_basic_auth_to_original_authorization() {
        let sigv4 = SigV4Options {
            region: Some("ap-southeast-2".to_string()),
            service: "execute-api".to_string(),
        };
        let server = MockServer::start().await;
        signed("GET", "/v1/config", &sigv4)
            .and(header("original-authorization", "Basic dXNlcjpwYXNz"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "overrides": { "warehouse": "s3://iceberg-catalog" },
                "defaults": {}
            })))
            .expect(1)
            .mount(&server)
            .await;
        signed("GET", "/v1/namespaces/db1", &sigv4)
            .and(header("original-authorization", "Basic dXNlcjpwYXNz"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "namespace": ["db1"],
                "properties": {}
            })))
            .expect(1)
            .mount(&server)
            .await;
        let properties = HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.uri())]);
        let catalog = IcebergRestCatalogProvider::new(
            String::new(),
            IcebergRestCatalogOptions {
                credentials: Arc::new(BasicCatalogCredentials::new("user", "pass")),
                properties,
                sigv4: Some(sigv4.clone()),
                vended_credentials: false,
            },
        )
        .unwrap();
        catalog
            .sigv4_state
            .get_or_init(|| test_new_sigv4_state(sigv4))
            .await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let result = catalog.get_database(&namespace).await.unwrap();
        assert_eq!(result.database, vec!["db1".to_string()]);
    }

    #[tokio::test]
    async fn sigv4_does_not_follow_redirects() {
        let sigv4 = SigV4Options {
            region: Some("us-east-1".to_string()),
            service: "execute-api".to_string(),
        };
        let server = MockServer::start().await;
        signed("GET", "/v1/config", &sigv4)
            .respond_with(
                ResponseTemplate::new(302)
                    .insert_header("location", format!("{}/elsewhere", server.uri())),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/elsewhere"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        let properties = HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.uri())]);
        let catalog = IcebergRestCatalogProvider::new(
            String::new(),
            IcebergRestCatalogOptions {
                credentials: Arc::new(EmptyCatalogCredentials),
                properties,
                sigv4: Some(sigv4.clone()),
                vended_credentials: false,
            },
        )
        .unwrap();
        catalog
            .sigv4_state
            .get_or_init(|| test_new_sigv4_state(sigv4))
            .await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let result = catalog.get_database(&namespace).await;
        assert!(
            matches!(&result, Err(CatalogError::External(err)) if err == "Failed to load config: unknown error: status code 302 Found"),
            "unexpected result: {result:?}"
        );
    }

    #[tokio::test]
    async fn with_auth_retry_retries_once_on_unauthorized() {
        let ctx = TestContext::new(None).await;
        let calls = AtomicUsize::new(0);
        let outcome: Result<(), ApiError<()>> = ctx
            .catalog
            .with_auth_retry(|_client| {
                let attempt = calls.fetch_add(1, Ordering::SeqCst);
                async move {
                    if attempt == 0 {
                        Err(error_with_status(reqwest::StatusCode::UNAUTHORIZED))
                    } else {
                        Ok(())
                    }
                }
            })
            .await
            .unwrap();
        assert!(outcome.is_ok());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn with_auth_retry_does_not_retry_more_than_once() {
        let ctx = TestContext::new(None).await;
        let calls = AtomicUsize::new(0);
        let outcome: Result<(), ApiError<()>> = ctx
            .catalog
            .with_auth_retry(|_client| {
                calls.fetch_add(1, Ordering::SeqCst);
                async move { Err(error_with_status(reqwest::StatusCode::UNAUTHORIZED)) }
            })
            .await
            .unwrap();
        assert!(outcome.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn with_auth_retry_does_not_retry_non_unauthorized() {
        let ctx = TestContext::new(None).await;
        let calls = AtomicUsize::new(0);
        let outcome: Result<(), ApiError<()>> = ctx
            .catalog
            .with_auth_retry(|_client| {
                calls.fetch_add(1, Ordering::SeqCst);
                async move {
                    Err(error_with_status(
                        reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                    ))
                }
            })
            .await
            .unwrap();
        assert!(outcome.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn drop_database_cascade_recovers_when_token_rotates_midway() {
        let dir = TempDir::new().unwrap();
        let token_path = dir.path().join("token");
        std::fs::write(&token_path, "token-a").unwrap();

        let server = MockServer::start().await;

        // Bootstrap config. Reachable with the original token.
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "overrides": { "warehouse": "s3://iceberg-catalog" },
                "defaults": {}
            })))
            .mount(&server)
            .await;

        // The namespace still holds one table when the cascade begins. Listing
        // is authorized with the original token.
        Mock::given(method("GET"))
            .and(path("/v1/namespaces/dbc/tables"))
            .and(header("authorization", "Bearer token-a"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "identifiers": [ { "namespace": ["dbc"], "name": "t1" } ]
            })))
            .mount(&server)
            .await;

        // The first drop of the table arrives with the old token. The server
        // rejects it with 401 and, at that moment, the projected token file
        // rotates to a new value (as kubelet would swap it).
        let rotate_path = token_path.clone();
        Mock::given(method("DELETE"))
            .and(path("/v1/namespaces/dbc/tables/t1"))
            .and(header("authorization", "Bearer token-a"))
            .respond_with(move |_req: &Request| {
                std::fs::write(&rotate_path, "token-b").unwrap();
                ResponseTemplate::new(401).set_body_json(serde_json::json!({
                    "error": {
                        "message": "token expired",
                        "type": "NotAuthorizedException",
                        "code": 401
                    }
                }))
            })
            .expect(1)
            .mount(&server)
            .await;

        // The retry re-reads the rotated token and is authorized.
        Mock::given(method("DELETE"))
            .and(path("/v1/namespaces/dbc/tables/t1"))
            .and(header("authorization", "Bearer token-b"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;

        // The remaining cascade requests all use the rotated token.
        Mock::given(method("GET"))
            .and(path("/v1/namespaces/dbc/views"))
            .and(header("authorization", "Bearer token-b"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "identifiers": []
            })))
            .expect(1)
            .mount(&server)
            .await;

        Mock::given(method("DELETE"))
            .and(path("/v1/namespaces/dbc"))
            .and(header("authorization", "Bearer token-b"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;

        let props = HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.uri())]);
        let options = IcebergRestCatalogOptions {
            credentials: Arc::new(FileCatalogCredentials::new(&token_path)),
            properties: props,
            sigv4: None,
            vended_credentials: false,
        };
        let catalog = IcebergRestCatalogProvider::new(String::new(), options).unwrap();

        let namespace = Namespace::try_from(vec!["dbc".to_string()]).unwrap();
        let result = catalog
            .drop_database(
                &namespace,
                DropDatabaseOptions {
                    if_exists: false,
                    cascade: true,
                },
            )
            .await;

        assert!(result.is_ok(), "cascade drop should succeed: {result:?}");
        // The rotated token is the one the file ends up holding, and every
        // mounted request expectation (including the retried table drop) is
        // verified when the server is dropped.
        assert_eq!(
            std::fs::read_to_string(&token_path).unwrap(),
            "token-b".to_string()
        );
    }

    #[tokio::test]
    async fn prefix_from_config_is_used_verbatim() {
        const PREFIX: &str = "arn%3Aaws%3As3tables%3Aus-east-1%3A111122223333%3Abucket%2Fb";

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "defaults": { "prefix": PREFIX },
                "overrides": {}
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(format!("/v1/{PREFIX}/namespaces")))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "namespaces": [] })),
            )
            .expect(1)
            .mount(&server)
            .await;

        let properties = HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.uri())]);
        let catalog =
            IcebergRestCatalogProvider::new(String::new(), test_options(properties)).unwrap();
        catalog.list_databases(None).await.unwrap();
    }

    #[tokio::test]
    async fn test_page_size_config_validation() {
        // Blank server override clears a client page size back to None.
        let cleared = load_merged_test_config(
            HashMap::new(),
            HashMap::from([(REST_CATALOG_PROP_PAGE_SIZE.to_string(), "10".to_string())]),
            HashMap::from([(REST_CATALOG_PROP_PAGE_SIZE.to_string(), " ".to_string())]),
            None,
        )
        .await;
        assert_eq!(cleared.page_size().unwrap(), None);

        // Invalid page size values fail validation on use.
        for invalid in ["0", "-1", "2147483648", "not-a-number"] {
            let config = load_merged_test_config(
                HashMap::new(),
                HashMap::from([(REST_CATALOG_PROP_PAGE_SIZE.to_string(), invalid.to_string())]),
                HashMap::new(),
                None,
            )
            .await;
            assert!(
                matches!(config.page_size(), Err(CatalogError::InvalidArgument(_))),
                "expected InvalidArgument for {invalid}"
            );
        }
    }

    #[tokio::test]
    async fn test_list_rejects_duplicate_next_page_token() {
        let ctx = TestContext::new(None).await;
        let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

        Mock::given(method("GET"))
            .and(path("/v1/namespaces/ns1/tables"))
            .and(query_param_is_missing("pageToken"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "identifiers": [{ "namespace": ["ns1"], "name": "t1" }],
                "next-page-token": "loop-token"
            })))
            .expect(1)
            .mount(&ctx.server)
            .await;

        Mock::given(method("GET"))
            .and(path("/v1/namespaces/ns1/tables"))
            .and(query_param("pageToken", "loop-token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "identifiers": [{ "namespace": ["ns1"], "name": "t2" }],
                "next-page-token": "loop-token"
            })))
            .expect(1)
            .mount(&ctx.server)
            .await;

        let err = ctx.catalog.list_tables(&namespace).await.unwrap_err();
        assert!(
            matches!(&err, CatalogError::External(msg) if msg.contains("duplicate next-page-token")),
            "unexpected error: {err:?}"
        );
    }

    #[tokio::test]
    async fn test_list_retries_with_empty_page_token_on_mandatory_pagination_400() {
        let ctx = TestContext::new(None).await;
        let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

        // First unpaginated request rejected with 400 (e.g. Polaris LIST_PAGINATION_MAX_PAGE_SIZE).
        Mock::given(method("GET"))
            .and(path("/v1/namespaces/ns1/tables"))
            .and(query_param_is_missing("pageToken"))
            .and(query_param_is_missing("pageSize"))
            .respond_with(iceberg_error_response(400, "BadRequestException"))
            .expect(1)
            .mount(&ctx.server)
            .await;

        // Retry with pageToken="" and fallback pageSize returns page 1 + next-page-token.
        Mock::given(method("GET"))
            .and(path("/v1/namespaces/ns1/tables"))
            .and(query_param("pageToken", ""))
            .and(query_param(
                "pageSize",
                REST_CATALOG_FALLBACK_PAGE_SIZE.to_string(),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "identifiers": [{ "namespace": ["ns1"], "name": "t1" }],
                "next-page-token": "page-2"
            })))
            .expect(1)
            .mount(&ctx.server)
            .await;

        Mock::given(method("GET"))
            .and(path("/v1/namespaces/ns1/tables"))
            .and(query_param("pageToken", "page-2"))
            .and(query_param(
                "pageSize",
                REST_CATALOG_FALLBACK_PAGE_SIZE.to_string(),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "identifiers": [{ "namespace": ["ns1"], "name": "t2" }],
                "next-page-token": null
            })))
            .expect(1)
            .mount(&ctx.server)
            .await;

        let tables = ctx.catalog.list_tables(&namespace).await.unwrap();
        let names: Vec<_> = tables.into_iter().map(|t| t.name).collect();
        assert_eq!(names, vec!["t1", "t2"]);

        // Genuine 400 that also fails with pageToken="" still propagates as an error.
        let bad_ns = Namespace::try_from(vec!["bad_ns".to_string()]).unwrap();
        Mock::given(method("GET"))
            .and(path("/v1/namespaces/bad%5Fns/tables"))
            .respond_with(iceberg_error_response(400, "BadRequestException"))
            .expect(2)
            .mount(&ctx.server)
            .await;
        assert!(ctx.catalog.list_tables(&bad_ns).await.is_err());
    }

    #[tokio::test]
    async fn test_typed_404_and_409_error_mapping() {
        let ctx = TestContext::new(None).await;
        let ns = Namespace::try_from(vec!["missing".to_string()]).unwrap();
        let dst = Namespace::try_from(vec!["dst".to_string()]).unwrap();

        // list_databases(Some(missing)) -> NotFound(Namespace)
        Mock::given(method("GET"))
            .and(path("/v1/namespaces"))
            .and(query_param("parent", "missing"))
            .respond_with(iceberg_error_response(404, "NoSuchNamespaceException"))
            .expect(1)
            .mount(&ctx.server)
            .await;
        assert!(matches!(
            ctx.catalog.list_databases(Some(&ns)).await,
            Err(CatalogError::NotFound(CatalogObject::Namespace, _))
        ));

        // list_tables(missing) -> NotFound(Namespace)
        Mock::given(method("GET"))
            .and(path("/v1/namespaces/missing/tables"))
            .respond_with(iceberg_error_response(404, "NoSuchNamespaceException"))
            .expect(1)
            .mount(&ctx.server)
            .await;
        assert!(matches!(
            ctx.catalog.list_tables(&ns).await,
            Err(CatalogError::NotFound(CatalogObject::Namespace, _))
        ));

        // get_table with NoSuchIcebergTableException -> NotFound(Table)
        Mock::given(method("GET"))
            .and(path("/v1/namespaces/missing/tables/fed"))
            .respond_with(iceberg_error_response(404, "NoSuchIcebergTableException"))
            .expect(1)
            .mount(&ctx.server)
            .await;
        assert!(matches!(
            ctx.catalog.get_table(&ns, "fed").await,
            Err(CatalogError::NotFound(CatalogObject::Table, _))
        ));

        // rename_table 404 (missing table) -> NotFound(Table)
        Mock::given(method("POST"))
            .and(path("/v1/tables/rename"))
            .respond_with(iceberg_error_response(404, "NoSuchTableException"))
            .up_to_n_times(1)
            .mount(&ctx.server)
            .await;
        assert!(matches!(
            ctx.catalog.rename_table(&ns, "src", &dst, "t").await,
            Err(CatalogError::NotFound(CatalogObject::Table, _))
        ));

        // rename_table 409 -> AlreadyExists(Table)
        Mock::given(method("POST"))
            .and(path("/v1/tables/rename"))
            .respond_with(iceberg_error_response(409, "AlreadyExistsException"))
            .up_to_n_times(1)
            .mount(&ctx.server)
            .await;
        assert!(matches!(
            ctx.catalog.rename_table(&ns, "src", &dst, "t").await,
            Err(CatalogError::AlreadyExists(CatalogObject::Table, _))
        ));

        // drop_table 404 with if_exists=false -> NotFound(Table)
        Mock::given(method("DELETE"))
            .and(path("/v1/namespaces/missing/tables/gone"))
            .respond_with(iceberg_error_response(404, "NoSuchTableException"))
            .expect(1)
            .mount(&ctx.server)
            .await;
        assert!(matches!(
            ctx.catalog
                .drop_table(
                    &ns,
                    "gone",
                    DropTableOptions {
                        if_exists: false,
                        purge: false,
                    }
                )
                .await,
            Err(CatalogError::NotFound(CatalogObject::Table, _))
        ));

        // drop_view 404 with if_exists=false -> NotFound(View)
        Mock::given(method("DELETE"))
            .and(path("/v1/namespaces/missing/views/gone"))
            .respond_with(iceberg_error_response(404, "NoSuchViewException"))
            .expect(1)
            .mount(&ctx.server)
            .await;
        assert!(matches!(
            ctx.catalog
                .drop_view(&ns, "gone", DropViewOptions { if_exists: false })
                .await,
            Err(CatalogError::NotFound(CatalogObject::View, _))
        ));

        // create_database 409 (if_not_exists=false) -> AlreadyExists(Namespace)
        Mock::given(method("POST"))
            .and(path("/v1/namespaces"))
            .respond_with(iceberg_error_response(409, "AlreadyExistsException"))
            .up_to_n_times(1)
            .mount(&ctx.server)
            .await;
        assert!(matches!(
            ctx.catalog
                .create_database(
                    &ns,
                    CreateDatabaseOptions {
                        if_not_exists: false,
                        comment: None,
                        location: None,
                        properties: vec![],
                    }
                )
                .await,
            Err(CatalogError::AlreadyExists(CatalogObject::Namespace, _))
        ));

        // create_database 404 (missing parent) -> NotFound(Namespace)
        Mock::given(method("POST"))
            .and(path("/v1/namespaces"))
            .respond_with(iceberg_error_response(404, "NoSuchNamespaceException"))
            .up_to_n_times(1)
            .mount(&ctx.server)
            .await;
        assert!(matches!(
            ctx.catalog
                .create_database(
                    &ns,
                    CreateDatabaseOptions {
                        if_not_exists: false,
                        comment: None,
                        location: None,
                        properties: vec![],
                    }
                )
                .await,
            Err(CatalogError::NotFound(CatalogObject::Namespace, _))
        ));

        // load_view_result 404 NoSuchNamespaceException -> NotFound(Namespace)
        Mock::given(method("GET"))
            .and(path("/v1/namespaces/missing/views/v1"))
            .respond_with(iceberg_error_response(404, "NoSuchNamespaceException"))
            .expect(1)
            .mount(&ctx.server)
            .await;
        assert!(matches!(
            ctx.catalog.get_view(&ns, "v1").await,
            Err(CatalogError::NotFound(CatalogObject::Namespace, _))
        ));
    }

    #[tokio::test]
    async fn test_register_table_sends_access_delegation_when_vended_enabled() {
        let ns = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let metadata_loc = "s3://bucket/warehouse/db1/reg/metadata/v1.metadata.json";
        let response_body = serde_json::json!({
            "metadata-location": metadata_loc,
            "metadata": {
                "format-version": 2,
                "table-uuid": "11111111-1111-1111-1111-111111111111",
                "location": "s3://bucket/warehouse/db1/reg",
                "last-updated-ms": 1700000000000_i64,
                "last-column-id": 1,
                "schemas": [{
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [{ "id": 1, "name": "id", "required": false, "type": "int" }]
                }],
                "current-schema-id": 0,
                "partition-specs": [{ "spec-id": 0, "fields": [] }],
                "default-spec-id": 0,
                "last-partition-id": 999,
                "sort-orders": [{ "order-id": 0, "fields": [] }],
                "default-sort-order-id": 0
            },
            "config": {
                "s3.endpoint": "http://127.0.0.1:9000",
                "client.region": "us-east-1",
                "s3.path-style-access": "true"
            },
            "storage-credentials": [{
                "prefix": "s3://bucket/warehouse/db1/reg",
                "config": {
                    "s3.access-key-id": "ASIA-TEST",
                    "s3.secret-access-key": "SECRET-TEST",
                    "s3.session-token": "TOKEN-TEST"
                }
            }]
        });

        // With vended_credentials=true, registerTable sends X-Iceberg-Access-Delegation,
        // extracts initial vended credentials, and caches table S3 defaults.
        let vended_ctx = TestContext::new_with_vended_credentials(None, HashMap::new(), true).await;
        Mock::given(method("POST"))
            .and(path("/v1/namespaces/db1/register"))
            .and(wiremock::matchers::header(
                "X-Iceberg-Access-Delegation",
                "vended-credentials",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(response_body.clone()))
            .expect(1)
            .mount(&vended_ctx.server)
            .await;

        let (_, update) = vended_ctx
            .catalog
            .create_table_with_credentials(
                &ns,
                "reg",
                CreateTableOptions {
                    columns: vec![],
                    comment: None,
                    constraints: vec![],
                    location: None,
                    format: "iceberg".to_string(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    cluster_by: None,
                    mode: sail_catalog::provider::CreateTableMode::Create,
                    properties: vec![(METADATA_LOCATION_KEY.to_string(), metadata_loc.to_string())],
                    is_external: true,
                    is_write_precondition: false,
                },
            )
            .await
            .unwrap();
        assert!(
            matches!(update, TableStorageCredentialsUpdate::Provided(entries) if entries.len() == 1)
        );
        assert!(matches!(
            vended_ctx.catalog.table_s3_defaults.get(&ns, "reg"),
            Some(defaults) if defaults.url.as_deref() == Some("http://127.0.0.1:9000")
        ));

        // With vended_credentials=false, registerTable omits X-Iceberg-Access-Delegation.
        let plain_ctx = TestContext::new_with_vended_credentials(None, HashMap::new(), false).await;
        Mock::given(method("POST"))
            .and(path("/v1/namespaces/db1/register"))
            .and(wiremock::matchers::header_exists(
                "X-Iceberg-Access-Delegation",
            ))
            .respond_with(ResponseTemplate::new(403))
            .expect(0)
            .mount(&plain_ctx.server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/namespaces/db1/register"))
            .respond_with(ResponseTemplate::new(200).set_body_json(response_body))
            .expect(1)
            .mount(&plain_ctx.server)
            .await;
        let _ = plain_ctx
            .catalog
            .create_table_with_credentials(
                &ns,
                "reg",
                CreateTableOptions {
                    columns: vec![],
                    comment: None,
                    constraints: vec![],
                    location: None,
                    format: "iceberg".to_string(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    cluster_by: None,
                    mode: sail_catalog::provider::CreateTableMode::Create,
                    properties: vec![(METADATA_LOCATION_KEY.to_string(), metadata_loc.to_string())],
                    is_external: true,
                    is_write_precondition: false,
                },
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn create_checks_an_explicit_version_even_without_defaults() {
        let ctx = TestContext::new(None).await;
        let ns = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        ctx.mock_post_json(
            &ctx.path("/namespaces/db1/tables"),
            create_table_response_with_access_session_hints(),
        )
        .await;
        let mut options = simple_create_table_options();
        options.is_write_precondition = false;
        options
            .properties
            .push(("format-version".into(), "3".into()));
        let error = ctx
            .catalog
            .create_table(&ns, "t", options)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("format-version 2 but requires at least 3")
        );
    }

    #[test]
    fn null_defaults_do_not_require_v3_or_override_required_fields() {
        let mut options = simple_create_table_options();
        options.columns[0].default = Some("NULL".into());
        assert!(matches!(
            columns_to_nested_fields(&options.columns),
            Err(CatalogError::InvalidArgument(_))
        ));
        options.columns[0].nullable = true;
        let fields = columns_to_nested_fields(&options.columns).unwrap();
        let schema = sail_iceberg::spec::Schema::builder()
            .with_fields(fields)
            .build()
            .unwrap();
        assert_eq!(
            sail_iceberg::operations::helpers::format_version_for_schema(&schema),
            FormatVersion::V1
        );
    }

    #[test]
    fn create_normalizes_version_aliases_before_schema_promotion() {
        let mut props = vec![("custom".into(), "value".into())];
        assert_eq!(
            normalize_iceberg_format_version(&mut props, FormatVersion::V1).unwrap(),
            FormatVersion::V1
        );
        assert_eq!(props.len(), 1);
        props.extend([
            ("metadata.format_version".into(), " v2 ".into()),
            ("FormatVersion".into(), "2".into()),
        ]);
        assert_eq!(
            normalize_iceberg_format_version(&mut props, FormatVersion::V3).unwrap(),
            FormatVersion::V3
        );
        assert_eq!(
            props,
            [
                ("custom".into(), "value".into()),
                ("format-version".into(), "3".into())
            ]
        );
        props.push(("format_version".into(), "1".into()));
        assert!(matches!(
            normalize_iceberg_format_version(&mut props, FormatVersion::V1),
            Err(CatalogError::InvalidArgument(_))
        ));
    }

    #[tokio::test]
    async fn create_rejects_downgraded_version_and_changed_defaults() {
        for staged in [false, true] {
            for (version, write_default, reason) in [(2, 42, "format-version"), (3, 43, "defaults")]
            {
                let ctx = TestContext::new(None).await;
                let ns = Namespace::try_from(vec!["db1".to_string()]).unwrap();
                let mut response = create_table_response_with_access_session_hints();
                response["metadata"]["format-version"] = serde_json::json!(version);
                let field = &mut response["metadata"]["schemas"][0]["fields"][0];
                field["initial-default"] = serde_json::json!(42);
                field["write-default"] = serde_json::json!(write_default);
                ctx.mock_post_json(&ctx.path("/namespaces/db1/tables"), response)
                    .await;
                let mut options = simple_create_table_options();
                options.is_write_precondition = false;
                options.columns[0].default = Some("42".into());
                let error = if staged {
                    Mock::given(method("GET"))
                        .and(path(ctx.path("/namespaces/db1/tables/t")))
                        .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                            "error": {"type": "NoSuchTableException", "code":404,"message":"missing"}
                        })))
                        .mount(&ctx.server).await;
                    ctx.catalog
                        .stage_table_replacement(&ns, "t", options.into())
                        .await
                        .unwrap_err()
                } else {
                    ctx.catalog
                        .create_table(&ns, "t", options)
                        .await
                        .unwrap_err()
                };
                assert!(error.to_string().contains(reason), "{error}");
                assert_eq!(error.to_string().contains("may already exist"), !staged);
            }
        }
    }

    #[tokio::test]
    async fn test_create_table_auto_promotes_v3_format_version() {
        let ctx = TestContext::new(None).await;
        let ns = Namespace::try_from(vec!["db1".to_string()]).unwrap();

        Mock::given(method("POST"))
            .and(path("/v1/namespaces/db1/tables"))
            .and(|req: &wiremock::Request| {
                let Ok(body) = serde_json::from_slice::<serde_json::Value>(&req.body) else {
                    return false;
                };
                body["properties"]["format-version"] == "3"
                    && body["schema"]["fields"][0]["initial-default"] == 42
                    && body["schema"]["fields"][0]["write-default"] == 42
            })
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "metadata-location": "s3://bucket/warehouse/db1/v3_tbl/metadata/v1.metadata.json",
                "metadata": {
                    "format-version": 3,
                    "table-uuid": "22222222-2222-2222-2222-222222222222",
                    "location": "s3://bucket/warehouse/db1/v3_tbl",
                    "last-updated-ms": 1700000000000_i64,
                    "last-column-id": 1,
                    "schemas": [{
                        "type": "struct",
                        "schema-id": 0,
                        "fields": [{
                            "id": 1,
                            "name": "id",
                            "required": false,
                            "type": "int",
                            "initial-default": 42,
                            "write-default": 42
                        }]
                    }],
                    "current-schema-id": 0,
                    "partition-specs": [{ "spec-id": 0, "fields": [] }],
                    "default-spec-id": 0,
                    "last-partition-id": 999,
                    "sort-orders": [{ "order-id": 0, "fields": [] }],
                    "default-sort-order-id": 0
                }
            })))
            .expect(1)
            .mount(&ctx.server)
            .await;

        let status = ctx
            .catalog
            .create_table(
                &ns,
                "v3_tbl",
                CreateTableOptions {
                    columns: vec![CreateTableColumnOptions {
                        name: "id".to_string(),
                        data_type: arrow::datatypes::DataType::Int32,
                        nullable: true,
                        comment: None,
                        default: Some("42".to_string()),
                        generated_always_as: None,
                        identity: None,
                        metadata: Default::default(),
                    }],
                    comment: None,
                    constraints: vec![],
                    location: None,
                    format: "iceberg".to_string(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    cluster_by: None,
                    mode: sail_catalog::provider::CreateTableMode::Create,
                    properties: vec![],
                    is_external: false,
                    is_write_precondition: false,
                },
            )
            .await
            .unwrap();
        assert_eq!(status.name, "v3_tbl");
    }

    #[tokio::test]
    async fn test_empty_warehouse_is_filtered_and_419_retries_and_maps_to_auth_expired() {
        let empty_wh = load_merged_test_config(
            HashMap::new(),
            HashMap::from([(REST_CATALOG_PROP_WAREHOUSE.to_string(), "  / ".to_string())]),
            HashMap::new(),
            None,
        )
        .await;
        assert_eq!(empty_wh.warehouse(), None);

        // HTTP 419 triggers token invalidation + one retry, and maps to AuthExpired if retry also fails.
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "defaults": {},
                "overrides": {}
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/namespaces"))
            .respond_with(ResponseTemplate::new(419).set_body_json(serde_json::json!({
                "error": {
                    "message": "Authentication timeout",
                    "type": "AuthenticationTimeoutException",
                    "code": 419
                }
            })))
            .expect(2)
            .mount(&server)
            .await;

        let catalog = IcebergRestCatalogProvider::new(
            "test".to_string(),
            test_options(HashMap::from([(
                REST_CATALOG_PROP_URI.to_string(),
                server.uri(),
            )])),
        )
        .unwrap();
        assert!(matches!(
            catalog.list_databases(None).await,
            Err(CatalogError::AuthExpired(_))
        ));
    }

    #[tokio::test]
    async fn test_advertised_load_credentials_does_not_latch_unsupported_on_non_iceberg_404() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "defaults": {},
                "overrides": {},
                "endpoints": ["GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials"]
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/namespaces/db1/tables/t1/credentials"))
            .respond_with(ResponseTemplate::new(404).set_body_string("proxy route not found"))
            .expect(1)
            .mount(&server)
            .await;

        let catalog = IcebergRestCatalogProvider::new(
            "test".to_string(),
            test_options_with_vended_credentials(
                HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.uri())]),
                true,
            ),
        )
        .unwrap();
        let ns = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let err = catalog
            .get_table_storage_credentials(
                &ns,
                "t1",
                TableStorageCredentialsRequest {
                    format: sail_common_datafusion::catalog::LakehouseFormat::Iceberg,
                    table_id: None,
                    location: "s3://bucket/db1/t1".to_string(),
                    access: sail_common_datafusion::catalog::StorageAccess::Read,
                    staging_table_id: None,
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::External(_)), "{err:?}");
        assert!(!catalog.load_credentials_unsupported.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn test_list_paginated_recovers_when_token_rotates_between_pages() {
        let dir = TempDir::new().unwrap();
        let token_path = dir.path().join("token");
        std::fs::write(&token_path, "token-a").unwrap();

        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "defaults": {},
                "overrides": {}
            })))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/v1/namespaces/ns1/tables"))
            .and(query_param_is_missing("pageToken"))
            .and(header("authorization", "Bearer token-a"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "identifiers": [{ "namespace": ["ns1"], "name": "t1" }],
                "next-page-token": "page-2"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let rotate_path = token_path.clone();
        Mock::given(method("GET"))
            .and(path("/v1/namespaces/ns1/tables"))
            .and(query_param("pageToken", "page-2"))
            .and(header("authorization", "Bearer token-a"))
            .respond_with(move |_req: &Request| {
                std::fs::write(&rotate_path, "token-b").unwrap();
                ResponseTemplate::new(401).set_body_json(serde_json::json!({
                    "error": {
                        "message": "token expired",
                        "type": "NotAuthorizedException",
                        "code": 401
                    }
                }))
            })
            .expect(1)
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/v1/namespaces/ns1/tables"))
            .and(query_param("pageToken", "page-2"))
            .and(header("authorization", "Bearer token-b"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "identifiers": [{ "namespace": ["ns1"], "name": "t2" }],
                "next-page-token": null
            })))
            .expect(1)
            .mount(&server)
            .await;

        let props = HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.uri())]);
        let options = IcebergRestCatalogOptions {
            credentials: Arc::new(FileCatalogCredentials::new(&token_path)),
            properties: props,
            sigv4: None,
            vended_credentials: false,
        };
        let catalog = IcebergRestCatalogProvider::new("rest".to_string(), options).unwrap();

        let namespace = Namespace::try_from(vec!["ns1".to_string()]).unwrap();
        let tables = catalog.list_tables(&namespace).await.unwrap();
        let names: Vec<String> = tables.into_iter().map(|t| t.name).collect();
        assert_eq!(names, vec!["t1", "t2"]);
    }

    #[tokio::test]
    async fn vended_credentials_never_leak_in_debug_or_serde() {
        let ctx = TestContext::new_with_vended_credentials(
            Some("rest"),
            HashMap::from([(
                REST_CATALOG_PROP_ACCESS_DELEGATION.to_string(),
                "vended-credentials".to_string(),
            )]),
            true,
        )
        .await;
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let location = "s3://bucket/warehouse/db1/secrettbl";
        let secret_key = "SUPER-SECRET-KEY-999";
        let secret_token = "SUPER-SECRET-TOKEN-888";
        let access_key = "ASIA-ACCESS-KEY-777";
        let response_body = serde_json::json!({
            "metadata-location": format!("{location}/metadata/v1.metadata.json"),
            "metadata": {
                "format-version": 2,
                "table-uuid": "12345678-1234-1234-1234-123456789012",
                "location": location,
                "last-sequence-number": 0,
                "last-updated-ms": 1,
                "last-column-id": 1,
                "current-schema-id": 0,
                "default-spec-id": 0,
                "last-partition-id": 999,
                "partition-specs": [{ "spec-id": 0, "fields": [] }],
                "default-sort-order-id": 0,
                "sort-orders": [{ "order-id": 0, "fields": [] }],
                "schemas": [{
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [{ "id": 1, "name": "id", "required": true, "type": "long" }]
                }]
            },
            "config": {
                "s3.endpoint": "http://127.0.0.1:8333",
                "client.region": "us-east-1",
                "s3.path-style-access": "true"
            },
            "storage-credentials": [{
                "prefix": location,
                "config": {
                    "s3.access-key-id": access_key,
                    "s3.secret-access-key": secret_key,
                    "s3.session-token": secret_token,
                    "s3.session-token-expires-at-ms": "1900000000000"
                }
            }]
        });

        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces/db1/tables/secrettbl")))
            .and(header("X-Iceberg-Access-Delegation", "vended-credentials"))
            .respond_with(ResponseTemplate::new(200).set_body_json(response_body))
            .expect(3)
            .mount(&ctx.server)
            .await;

        let (_, resolved) = ctx
            .catalog
            .get_lakehouse_table(
                &namespace,
                "secrettbl",
                sail_catalog::lakehouse::ResolveLakehouseTableRequest {
                    catalog_table: vec!["rest".into(), "db1".into(), "secrettbl".into()],
                    operation: LakehouseOperation::Read,
                    requested_format: Some(LakehouseFormat::Iceberg),
                    options: vec![],
                },
            )
            .await
            .unwrap();
        assert!(resolved.initial_credentials.has_credentials());

        let create_plan = sail_catalog::lakehouse::LakehouseCreatePlan {
            table: resolved.clone(),
            materialization: sail_catalog::lakehouse::LakehouseCreateMaterialization::None,
            staged: None,
        };

        let mut reload_request = table_read_access_request();
        reload_request.context.rest_session = None;
        let session = ctx
            .catalog
            .begin_table_access(&namespace, "secrettbl", reload_request)
            .await
            .unwrap();
        assert!(session.initial_credentials.has_credentials());

        let mut replace_options = simple_create_table_options();
        replace_options.mode = sail_catalog::provider::CreateTableMode::Replace;
        let staged = ctx
            .catalog
            .stage_table_replacement(
                &namespace,
                "secrettbl",
                StageTableOptions::Definition(replace_options),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(staged.initial_credentials.has_credentials());

        let sensitive_props = HashMap::from([
            (
                REST_CATALOG_PROP_URI.to_string(),
                format!(
                    "https://user:{secret_key}@catalog.example.com/api?token={secret_token}#frag"
                ),
            ),
            (
                "header.Authorization".to_string(),
                format!("Bearer {secret_token}"),
            ),
            ("oauth2.credential".to_string(), secret_key.to_string()),
            ("x.api-key".to_string(), access_key.to_string()),
        ]);
        let debug_options = IcebergRestCatalogOptions {
            credentials: Arc::new(BasicCatalogCredentials::new("user", secret_key)),
            properties: sensitive_props.clone(),
            sigv4: None,
            vended_credentials: true,
        };
        let debug_config = CatalogConfig::from_single_layer(Cow::Borrowed(&sensitive_props));

        let outputs = [
            format!("{resolved:?}"),
            format!("{create_plan:?}"),
            format!("{session:?}"),
            format!("{staged:?}"),
            serde_json::to_string(&staged.replacement).unwrap(),
            format!("{:?}", session.context),
            serde_json::to_string(&session.context).unwrap(),
            format!("{debug_options:?}"),
            format!("{debug_config:?}"),
        ];
        for output in outputs {
            assert!(!output.contains(access_key), "leaked access key: {output}");
            assert!(!output.contains(secret_key), "leaked secret key: {output}");
            assert!(
                !output.contains(secret_token),
                "leaked session token: {output}"
            );
        }
    }

    #[test]
    fn rest_table_session_fingerprint_is_invariant_to_secret_rotation() {
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let make_result = |s3_ak: &str,
                           s3_sk: &str,
                           s3_tok: &str,
                           s3_exp: &str,
                           sas: &str,
                           sas_exp: &str,
                           gcs: &str,
                           gcs_exp: &str,
                           bearer: &str,
                           endpoint: &str|
         -> crate::r#gen::LoadTableResult {
            serde_json::from_value(serde_json::json!({
                "metadata-location": "s3://bucket/warehouse/db1/t1/metadata/v1.metadata.json",
                "metadata": {
                    "format-version": 2,
                    "table-uuid": "11111111-2222-3333-4444-555555555555",
                    "location": "s3://bucket/warehouse/db1/t1",
                    "last-sequence-number": 0,
                    "last-updated-ms": 1_700_000_000_000_i64,
                    "last-column-id": 1,
                    "current-schema-id": 0,
                    "schemas": [{
                        "type": "struct",
                        "schema-id": 0,
                        "fields": [{"id": 1, "name": "id", "required": true, "type": "int"}]
                    }],
                    "default-spec-id": 0,
                    "partition-specs": [{"spec-id": 0, "fields": []}],
                    "last-partition-id": 999,
                    "default-sort-order-id": 0,
                    "sort-orders": [{"order-id": 0, "fields": []}],
                    "properties": {}
                },
                "config": {
                    "s3.endpoint": endpoint,
                    "client.region": "us-east-1",
                    "token": bearer,
                    "s3.access-key-id": s3_ak,
                    "s3.secret-access-key": s3_sk,
                    "s3.session-token": s3_tok,
                    "s3.session-token-expires-at-ms": s3_exp
                },
                "storage-credentials": [
                    {
                        "prefix": "s3://bucket/warehouse/db1/t1",
                        "config": {
                            "s3.endpoint": endpoint,
                            "s3.access-key-id": s3_ak,
                            "s3.secret-access-key": s3_sk,
                            "s3.session-token": s3_tok,
                            "s3.session-token-expires-at-ms": s3_exp,
                            "expiration-time": s3_exp,
                            "adls.sas-token.acct.dfs.core.windows.net": sas,
                            "adls.sas-token-expires-at-ms.acct.dfs.core.windows.net": sas_exp,
                            "gcs.oauth2.token": gcs,
                            "gcs.oauth2.token-expires-at": gcs_exp
                        }
                    }
                ]
            }))
            .unwrap()
        };

        let first = make_result(
            "ASIA-1",
            "secret-1",
            "tok-1",
            "1800000000000",
            "sv=1",
            "1800000000001",
            "ya29.1",
            "1800000000002",
            "bearer-1",
            "http://minio:9000",
        );
        let rotated = make_result(
            "ASIA-2",
            "secret-2",
            "tok-2",
            "1900000000000",
            "sv=2",
            "1900000000001",
            "ya29.2",
            "1900000000002",
            "bearer-2",
            "http://minio:9000",
        );
        let different_endpoint = make_result(
            "ASIA-2",
            "secret-2",
            "tok-2",
            "1900000000000",
            "sv=2",
            "1900000000001",
            "ya29.2",
            "1900000000002",
            "bearer-2",
            "http://other-minio:9000",
        );

        let fp_first = IcebergRestCatalogProvider::rest_table_session_fingerprint(
            "rest", &namespace, "t1", None, false, &first,
        );
        let fp_rotated = IcebergRestCatalogProvider::rest_table_session_fingerprint(
            "rest", &namespace, "t1", None, false, &rotated,
        );
        let fp_different_endpoint = IcebergRestCatalogProvider::rest_table_session_fingerprint(
            "rest",
            &namespace,
            "t1",
            None,
            false,
            &different_endpoint,
        );

        assert_eq!(fp_first, fp_rotated);
        assert_ne!(fp_first, fp_different_endpoint);

        // Verify `remote_signing_enabled` trims whitespace.
        let empty_props = HashMap::new();
        let catalog_config = CatalogConfig::from_single_layer(Cow::Borrowed(&empty_props));
        let padded_table_cfg = HashMap::from([(
            crate::credentials::S3_REMOTE_SIGNING_ENABLED_KEY.to_string(),
            "  TRUE \n".to_string(),
        )]);
        assert!(IcebergRestCatalogProvider::remote_signing_enabled(
            Some(&padded_table_cfg),
            &catalog_config
        ));
    }

    #[tokio::test]
    async fn authorization_header_is_marked_sensitive() {
        let props = HashMap::from([(
            REST_CATALOG_PROP_URI.to_string(),
            "https://catalog.example.com".to_string(),
        )]);
        let config = CatalogConfig::from_single_layer(Cow::Borrowed(&props));
        let credentials: Arc<dyn CatalogCredentials> =
            Arc::new(BasicCatalogCredentials::new("user", "super-secret-pass"));
        let (client, _) = IcebergRestCatalogProvider::configuration(
            &config,
            &credentials,
            reqwest::Client::new(),
            None,
        )
        .await
        .unwrap();
        let auth = client.headers.get(reqwest::header::AUTHORIZATION).unwrap();
        assert!(auth.is_sensitive());
        let debug_headers = format!("{:?}", client.headers);
        assert!(
            !debug_headers.contains("Basic ") && !debug_headers.contains("super-secret-pass"),
            "Authorization header leaked in Debug: {debug_headers}"
        );
    }

    #[tokio::test]
    async fn oauth_credentials_invalidate_and_refresh_on_401() {
        let server = MockServer::start().await;
        let token_calls = Arc::new(AtomicUsize::new(0));
        let token_calls_clone = token_calls.clone();
        Mock::given(method("POST"))
            .and(path("/v1/oauth/tokens"))
            .respond_with(move |_req: &Request| {
                let n = token_calls_clone.fetch_add(1, Ordering::SeqCst) + 1;
                ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "access_token": format!("oauth-tok-{n}"),
                    "token_type": "bearer",
                    "expires_in": 3600
                }))
            })
            .expect(7)
            .mount(&server)
            .await;

        // Each endpoint rejects the first request and its retry. The next
        // request must start with a fresh token and still get its own retry.
        for (endpoint, rejected) in [("/v1/config", 1..=3), ("/v1/namespaces/db1", 4..=6)] {
            for n in rejected {
                Mock::given(method("GET"))
                    .and(path(endpoint))
                    .and(header("authorization", format!("Bearer oauth-tok-{n}")))
                    .respond_with(ResponseTemplate::new(401).set_body_json(serde_json::json!({
                        "error": {
                            "message": "token revoked",
                            "type": "NotAuthorizedException",
                            "code": 401
                        }
                    })))
                    .expect(1)
                    .mount(&server)
                    .await;
            }
        }

        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .and(header("authorization", "Bearer oauth-tok-4"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "overrides": { "warehouse": "s3://iceberg-catalog" },
                "defaults": {}
            })))
            .expect(1)
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/v1/namespaces/db1"))
            .and(header("authorization", "Bearer oauth-tok-7"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "namespace": ["db1"],
                "properties": {}
            })))
            .expect(1)
            .mount(&server)
            .await;

        let oauth = crate::OAuthCatalogCredentials::try_new(crate::OAuthOptions {
            token_url: crate::resolve_oauth_token_url(&server.uri(), None).unwrap(),
            client_id: Some("cid".to_string()),
            client_secret: secrecy::SecretString::from("csec".to_string()),
            scope: None,
            audience: None,
            resource: None,
            headers: Default::default(),
        })
        .unwrap();
        let properties = HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.uri())]);
        let catalog = IcebergRestCatalogProvider::new(
            String::new(),
            IcebergRestCatalogOptions {
                credentials: Arc::new(oauth),
                properties,
                sigv4: None,
                vended_credentials: false,
            },
        )
        .unwrap();

        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        assert!(matches!(
            catalog.resolved_catalog_config().await,
            Err(CatalogError::Unauthorized(_))
        ));
        assert_eq!(token_calls.load(Ordering::SeqCst), 2);

        assert!(matches!(
            catalog.get_database(&namespace).await,
            Err(CatalogError::Unauthorized(_))
        ));
        assert_eq!(token_calls.load(Ordering::SeqCst), 5);

        let result = catalog.get_database(&namespace).await.unwrap();
        assert_eq!(result.database, vec!["db1".to_string()]);
    }

    #[tokio::test]
    async fn sigv4_moves_oauth_bearer_to_original_authorization() {
        let sigv4 = SigV4Options {
            region: Some("us-east-1".to_string()),
            service: "execute-api".to_string(),
        };
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/oauth/tokens"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "oauth-sigv4-tok",
                "token_type": "bearer",
                "expires_in": 3600
            })))
            .expect(1)
            .mount(&server)
            .await;
        signed("GET", "/v1/config", &sigv4)
            .and(header("original-authorization", "Bearer oauth-sigv4-tok"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "overrides": { "warehouse": "s3://iceberg-catalog" },
                "defaults": {}
            })))
            .expect(1)
            .mount(&server)
            .await;
        signed("GET", "/v1/namespaces/db1", &sigv4)
            .and(header("original-authorization", "Bearer oauth-sigv4-tok"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "namespace": ["db1"],
                "properties": {}
            })))
            .expect(1)
            .mount(&server)
            .await;

        let oauth = crate::OAuthCatalogCredentials::try_new(crate::OAuthOptions {
            token_url: crate::resolve_oauth_token_url(&server.uri(), None).unwrap(),
            client_id: Some("cid".to_string()),
            client_secret: secrecy::SecretString::from("csec".to_string()),
            scope: None,
            audience: None,
            resource: None,
            headers: Default::default(),
        })
        .unwrap();
        let properties = HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.uri())]);
        let catalog = IcebergRestCatalogProvider::new(
            String::new(),
            IcebergRestCatalogOptions {
                credentials: Arc::new(oauth),
                properties,
                sigv4: Some(sigv4.clone()),
                vended_credentials: false,
            },
        )
        .unwrap();
        catalog
            .sigv4_state
            .get_or_init(|| test_new_sigv4_state(sigv4))
            .await;

        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let result = catalog.get_database(&namespace).await.unwrap();
        assert_eq!(result.database, vec!["db1".to_string()]);
    }

    #[tokio::test]
    async fn commit_table_sends_fixed_content_length_without_chunked_encoding() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "overrides": {},
                "defaults": {}
            })))
            .expect(1)
            .mount(&server)
            .await;

        let commit_saw_content_length = Arc::new(AtomicUsize::new(0));
        let commit_saw_chunked = Arc::new(AtomicUsize::new(0));
        let cl_clone = commit_saw_content_length.clone();
        let chunked_clone = commit_saw_chunked.clone();
        Mock::given(method("POST"))
            .and(path("/v1/namespaces/PUBLIC/tables/TEST%5FTABLE"))
            .respond_with(move |req: &Request| {
                if req.headers.contains_key("content-length") {
                    cl_clone.fetch_add(1, Ordering::SeqCst);
                }
                if req.headers.contains_key("transfer-encoding") {
                    chunked_clone.fetch_add(1, Ordering::SeqCst);
                }
                let body: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
                assert_eq!(
                    body["requirements"][0],
                    serde_json::json!({
                        "type": "assert-ref-snapshot-id",
                        "ref": "main",
                        "snapshot-id": null
                    })
                );
                ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "metadata-location": "s3://bucket/table/metadata/v2.metadata.json",
                    "metadata": {
                        "format-version": 2,
                        "table-uuid": "11111111-2222-3333-4444-555555555555",
                        "location": "s3://bucket/table",
                        "last-sequence-number": 0,
                        "last-updated-ms": 1_700_000_000_000_i64,
                        "last-column-id": 1,
                        "current-schema-id": 0,
                        "schemas": [{
                            "type": "struct",
                            "schema-id": 0,
                            "fields": [{"id": 1, "name": "id", "required": true, "type": "int"}]
                        }],
                        "default-spec-id": 0,
                        "partition-specs": [{"spec-id": 0, "fields": []}],
                        "last-partition-id": 999,
                        "default-sort-order-id": 0,
                        "sort-orders": [{"order-id": 0, "fields": []}],
                        "properties": {}
                    }
                }))
            })
            .expect(1)
            .mount(&server)
            .await;

        let catalog = IcebergRestCatalogProvider::new(
            "horizon".to_string(),
            IcebergRestCatalogOptions {
                credentials: Arc::new(sail_catalog::credentials::EmptyCatalogCredentials),
                properties: HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.uri())]),
                sigv4: None,
                vended_credentials: false,
            },
        )
        .unwrap();

        let namespace = Namespace::try_from(vec!["PUBLIC".to_string()]).unwrap();
        let context =
            sail_common_datafusion::catalog::LakehouseExecutionContext::catalog_table_context(
                sail_common_datafusion::catalog::CatalogProviderId("horizon".to_string()),
                vec![
                    "horizon".to_string(),
                    "PUBLIC".to_string(),
                    "TEST_TABLE".to_string(),
                ],
                sail_common_datafusion::catalog::CatalogTableIdentity {
                    table_id: Some("11111111-2222-3333-4444-555555555555".to_string()),
                    table_uri: Some("s3://bucket/table".to_string()),
                },
                sail_common_datafusion::catalog::LakehouseOperation::Write,
                sail_common_datafusion::catalog::LakehouseFormat::Iceberg,
                sail_common_datafusion::catalog::LakehouseAuthority::CatalogAuthoritative {
                    lifecycle: sail_common_datafusion::catalog::TableLifecycle::Managed,
                    pointer: sail_common_datafusion::catalog::MetadataPointerAuthority::IcebergRest,
                    commit: sail_common_datafusion::catalog::CommitAuthority::IcebergRestCommit,
                },
                ScanAuthority::ClientLakeSource,
            );
        let outcome = catalog
            .commit_lakehouse_table(
                &namespace,
                "TEST_TABLE",
                LakehouseCommitRequest {
                    context,
                    format: "iceberg".to_string(),
                    requirements: vec![serde_json::json!({
                        "type": "assert-ref-snapshot-id",
                        "ref": "main",
                        "snapshot-id": null
                    })],
                    updates: vec![serde_json::json!({
                        "action": "set-properties",
                        "updates": {"k": "v"}
                    })],
                    payload: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(outcome, LakehouseCommitOutcome::Committed { .. }));
        assert_eq!(commit_saw_content_length.load(Ordering::SeqCst), 1);
        assert_eq!(commit_saw_chunked.load(Ordering::SeqCst), 0);
    }

    fn sample_view_load_response(metadata_location: &str, sql: &str) -> serde_json::Value {
        serde_json::json!({
            "metadata-location": metadata_location,
            "metadata": {
                "view-uuid": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
                "format-version": 1,
                "location": "s3://bucket/warehouse/db1/v1",
                "current-version-id": 2,
                "versions": [{
                    "version-id": 2,
                    "timestamp-ms": 1_700_000_000_000_i64,
                    "schema-id": 0,
                    "summary": { "engine-name": "sail" },
                    "representations": [{
                        "type": "sql",
                        "sql": sql,
                        "dialect": "spark"
                    }],
                    "default-namespace": ["db1"]
                }],
                "version-log": [{
                    "timestamp-ms": 1_700_000_000_000_i64,
                    "version-id": 2
                }],
                "schemas": [{
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [
                        {"id": 1, "name": "id", "required": true, "type": "int"}
                    ]
                }],
                "properties": {
                    "comment": "registered view comment",
                    "owner": "data-eng"
                }
            }
        })
    }

    fn sample_unregister_table_response(
        metadata_location: &str,
        snapshot_id: Option<i64>,
    ) -> serde_json::Value {
        let mut metadata = serde_json::json!({
            "format-version": 2,
            "table-uuid": "11111111-2222-3333-4444-555555555555",
            "location": "s3://bucket/warehouse/db1/t1",
            "last-sequence-number": 1,
            "last-updated-ms": 1_700_000_000_000_i64,
            "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [{
                "type": "struct",
                "schema-id": 0,
                "fields": [{"id": 1, "name": "id", "required": true, "type": "int"}]
            }],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {}
        });
        if let Some(id) = snapshot_id {
            metadata["current-snapshot-id"] = serde_json::json!(id);
            metadata["refs"] = serde_json::json!({
                "main": { "snapshot-id": id, "type": "branch" }
            });
        }
        serde_json::json!({
            "metadata-location": metadata_location,
            "metadata": metadata
        })
    }

    async fn mock_catalog_with_config(
        config_response: serde_json::Value,
    ) -> (MockServer, IcebergRestCatalogProvider) {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(config_response))
            .expect(1)
            .mount(&server)
            .await;
        let catalog = IcebergRestCatalogProvider::new(
            "rest".to_string(),
            test_options(HashMap::from([(
                REST_CATALOG_PROP_URI.to_string(),
                server.uri(),
            )])),
        )
        .unwrap();
        (server, catalog)
    }

    #[tokio::test]
    async fn test_alter_database_properties_and_location() {
        for prefix in [None, Some("warehouse_a")] {
            let mut overrides = serde_json::Map::new();
            if let Some(p) = prefix {
                overrides.insert("prefix".to_string(), serde_json::json!(p));
            }
            let (server, catalog) = mock_catalog_with_config(serde_json::json!({
                "overrides": overrides,
                "defaults": {},
                "endpoints": [
                    "POST /v1/{prefix}/namespaces/{namespace}/properties"
                ]
            }))
            .await;
            let route_prefix = prefix.map(|p| format!("/{p}")).unwrap_or_default();
            let endpoint_path = format!("/v1{route_prefix}/namespaces/db1%1Fsub/properties");
            let ns = Namespace::try_from(vec!["db1".to_string(), "sub".to_string()]).unwrap();

            Mock::given(method("POST"))
                .and(path(&endpoint_path))
                .and(body_json(serde_json::json!({
                    "updates": { "owner": "alice", "comment": "analytics" }
                })))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "removed": [],
                    "updated": ["owner", "comment"],
                    "missing": []
                })))
                .expect(1)
                .mount(&server)
                .await;

            catalog
                .alter_database(
                    &ns,
                    AlterDatabaseOptions::SetProperties {
                        properties: vec![
                            ("owner".to_string(), "alice".to_string()),
                            ("comment".to_string(), "analytics".to_string()),
                        ],
                    },
                )
                .await
                .unwrap();

            Mock::given(method("POST"))
                .and(path(&endpoint_path))
                .and(body_json(serde_json::json!({
                    "updates": { "location": "s3://bucket/new_loc" }
                })))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "removed": [],
                    "updated": ["location"],
                    "missing": []
                })))
                .expect(1)
                .mount(&server)
                .await;

            catalog
                .alter_database(
                    &ns,
                    AlterDatabaseOptions::SetLocation {
                        location: "s3://bucket/new_loc".to_string(),
                    },
                )
                .await
                .unwrap();

            Mock::given(method("POST"))
                .and(path(&endpoint_path))
                .and(body_json(serde_json::json!({
                    "removals": ["owner", "ghost"]
                })))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "removed": ["owner"],
                    "updated": [],
                    "missing": ["ghost"]
                })))
                .expect(1)
                .mount(&server)
                .await;

            // IF EXISTS ignores missing keys reported by the server (and does not need pre-GET).
            catalog
                .alter_database(
                    &ns,
                    AlterDatabaseOptions::UnsetProperties {
                        keys: vec!["owner".to_string(), "ghost".to_string()],
                        if_exists: true,
                    },
                )
                .await
                .unwrap();

            // Without IF EXISTS, pre-validation loads namespace metadata and rejects missing keys
            // BEFORE issuing POST /properties so existing keys are never partially deleted.
            let ns_path = format!("/v1{route_prefix}/namespaces/db1%1Fsub");
            Mock::given(method("GET"))
                .and(path(&ns_path))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "namespace": ["db1", "sub"],
                    "properties": { "keep": "v1", "other": "v2" }
                })))
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path(&endpoint_path))
                .and(body_json(serde_json::json!({
                    "removals": ["keep", "missing"]
                })))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "removed": ["keep"],
                    "updated": [],
                    "missing": ["missing"]
                })))
                .expect(0)
                .mount(&server)
                .await;

            let err = catalog
                .alter_database(
                    &ns,
                    AlterDatabaseOptions::UnsetProperties {
                        keys: vec![
                            "keep".to_string(),
                            "keep".to_string(),
                            "missing".to_string(),
                        ],
                        if_exists: false,
                    },
                )
                .await
                .unwrap_err();
            assert!(
                matches!(err, CatalogError::InvalidArgument(ref msg) if msg.contains("missing")),
                "expected InvalidArgument mentioning missing, got {err:?}"
            );
        }

        // Concurrent race: pre-GET sees the key, another writer removes it before POST, and
        // post-POST response.missing still reports InvalidArgument.
        let (server, catalog) = mock_catalog_with_config(serde_json::json!({
            "overrides": {},
            "defaults": {},
            "endpoints": [
                "GET /v1/{prefix}/namespaces/{namespace}",
                "POST /v1/{prefix}/namespaces/{namespace}/properties"
            ]
        }))
        .await;
        let ns = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        Mock::given(method("GET"))
            .and(path("/v1/namespaces/db1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "namespace": ["db1"],
                "properties": { "owner": "alice", "ghost": "raced" }
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/namespaces/db1/properties"))
            .and(body_json(serde_json::json!({
                "removals": ["owner", "ghost"]
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "removed": ["owner"],
                "updated": [],
                "missing": ["ghost"]
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .alter_database(
                &ns,
                AlterDatabaseOptions::UnsetProperties {
                    keys: vec!["owner".to_string(), "ghost".to_string()],
                    if_exists: false,
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::InvalidArgument(ref msg) if msg.contains("ghost")),
            "expected InvalidArgument mentioning ghost, got {err:?}"
        );
    }

    #[tokio::test]
    async fn test_alter_database_errors_and_unsupported_endpoints() {
        let ns = Namespace::try_from(vec!["missing_ns".to_string()]).unwrap();

        // /v1/config endpoints omission fails fast without issuing an HTTP request.
        let (_server, catalog) = mock_catalog_with_config(serde_json::json!({
            "overrides": {},
            "defaults": {},
            "endpoints": ["GET /v1/{prefix}/namespaces"]
        }))
        .await;
        let err = catalog
            .alter_database(
                &ns,
                AlterDatabaseOptions::SetProperties {
                    properties: vec![("k".to_string(), "v".to_string())],
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::NotSupported(_)), "{err:?}");

        // Supporting server 404 NoSuchNamespaceException -> NotFound(Namespace).
        let (server, catalog) = mock_catalog_with_config(serde_json::json!({
            "overrides": {},
            "defaults": {}
        }))
        .await;
        Mock::given(method("POST"))
            .and(path("/v1/namespaces/missing%5Fns/properties"))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "message": "Namespace does not exist: missing_ns",
                    "type": "NoSuchNamespaceException",
                    "code": 404
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .alter_database(
                &ns,
                AlterDatabaseOptions::SetProperties {
                    properties: vec![("k".to_string(), "v".to_string())],
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::NotFound(CatalogObject::Namespace, _)),
            "{err:?}"
        );

        // Structured non-entity 404 (NoSuchWarehouseException) must NOT be misclassified as NotSupported.
        let (server, catalog) = mock_catalog_with_config(serde_json::json!({
            "overrides": {},
            "defaults": {}
        }))
        .await;
        Mock::given(method("POST"))
            .and(path("/v1/namespaces/missing%5Fns/properties"))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "message": "Warehouse does not exist",
                    "type": "NoSuchWarehouseException",
                    "code": 404
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .alter_database(
                &ns,
                AlterDatabaseOptions::SetProperties {
                    properties: vec![("k".to_string(), "v".to_string())],
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::External(_)),
            "NoSuchWarehouseException expected External (not NotSupported), got {err:?}"
        );

        // Non-supporting server HTTP 404 (empty/non-Iceberg), 405, 406, 501 -> NotSupported.
        for status in [404_u16, 405, 406, 501] {
            let (server, catalog) = mock_catalog_with_config(serde_json::json!({
                "overrides": {},
                "defaults": {}
            }))
            .await;
            Mock::given(method("POST"))
                .and(path("/v1/namespaces/missing%5Fns/properties"))
                .respond_with(ResponseTemplate::new(status))
                .expect(1)
                .mount(&server)
                .await;
            let err = catalog
                .alter_database(
                    &ns,
                    AlterDatabaseOptions::SetProperties {
                        properties: vec![("k".to_string(), "v".to_string())],
                    },
                )
                .await
                .unwrap_err();
            assert!(
                matches!(err, CatalogError::NotSupported(_)),
                "status {status} expected NotSupported, got {err:?}"
            );
        }

        // Structured 404 UnsupportedOperationException -> NotSupported.
        let (server, catalog) = mock_catalog_with_config(serde_json::json!({
            "overrides": {},
            "defaults": {}
        }))
        .await;
        Mock::given(method("POST"))
            .and(path("/v1/namespaces/missing%5Fns/properties"))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "message": "Operation not supported",
                    "type": "UnsupportedOperationException",
                    "code": 404
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .alter_database(
                &ns,
                AlterDatabaseOptions::SetProperties {
                    properties: vec![("k".to_string(), "v".to_string())],
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::NotSupported(_)), "{err:?}");

        // HTTP 503 after server may have committed -> CommitStateUnknown.
        let (server, catalog) = mock_catalog_with_config(serde_json::json!({
            "overrides": {},
            "defaults": {}
        }))
        .await;
        Mock::given(method("POST"))
            .and(path("/v1/namespaces/missing%5Fns/properties"))
            .respond_with(ResponseTemplate::new(503).set_body_json(serde_json::json!({
                "error": {
                    "message": "Service unavailable after commit",
                    "type": "ServiceUnavailableException",
                    "code": 503
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .alter_database(
                &ns,
                AlterDatabaseOptions::SetProperties {
                    properties: vec![("k".to_string(), "v".to_string())],
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::CommitStateUnknown(_)),
            "HTTP 503 expected CommitStateUnknown, got {err:?}"
        );
    }

    #[tokio::test]
    async fn rename_table_distinguishes_missing_namespace_and_source() {
        let src = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let dst = Namespace::try_from(vec!["db2".to_string()]).unwrap();
        for (kind, message, expected) in [
            (
                "NoSuchNamespaceException",
                "Namespace does not exist: db1",
                Some((CatalogObject::Namespace, "db1")),
            ),
            (
                "NoSuchNamespaceException",
                "Namespace does not exist",
                Some((CatalogObject::Namespace, "db1 or db2")),
            ),
            (
                "NoSuchNamespaceException",
                "Namespace does not exist: db2",
                Some((CatalogObject::Namespace, "db2")),
            ),
            (
                "NoSuchTableException",
                "Table does not exist: db1.t",
                Some((CatalogObject::Table, "db1.t")),
            ),
            ("NoSuchWarehouseException", "Warehouse not found", None),
        ] {
            let (server, catalog) = mock_catalog_with_config(serde_json::json!({
                "overrides": {}, "defaults": {}
            }))
            .await;
            Mock::given(method("POST"))
                .and(path("/v1/tables/rename"))
                .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                    "error": {"type": kind, "message": message, "code": 404}
                })))
                .expect(1)
                .mount(&server)
                .await;
            let err = catalog
                .rename_table(&src, "t", &dst, "renamed")
                .await
                .unwrap_err();
            match expected {
                Some((object, name)) => assert!(
                    matches!(&err, CatalogError::NotFound(o, n) if *o == object && n == name),
                    "{kind}: {err:?}"
                ),
                None => assert!(matches!(err, CatalogError::External(_)), "{kind}: {err:?}"),
            }
        }
    }

    #[tokio::test]
    async fn test_rename_view_success_and_errors() {
        let src_ns = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let dst_ns = Namespace::try_from(vec!["db2".to_string()]).unwrap();

        // Success with prefix.
        let (server, catalog) = mock_catalog_with_config(serde_json::json!({
            "overrides": { "prefix": "cat1" },
            "defaults": {},
            "endpoints": ["POST /v1/{prefix}/views/rename"]
        }))
        .await;
        Mock::given(method("POST"))
            .and(path("/v1/cat1/views/rename"))
            .and(body_json(serde_json::json!({
                "source": { "namespace": ["db1"], "name": "v1" },
                "destination": { "namespace": ["db2"], "name": "v2" }
            })))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;
        catalog
            .rename_view(&src_ns, "v1", &dst_ns, "v2")
            .await
            .unwrap();

        // Entity not found (NoSuchViewException) and conflict (AlreadyExistsException).
        let (server, catalog) = mock_catalog_with_config(serde_json::json!({
            "overrides": {},
            "defaults": {}
        }))
        .await;
        Mock::given(method("POST"))
            .and(path("/v1/views/rename"))
            .and(body_json(serde_json::json!({
                "source": { "namespace": ["db1"], "name": "absent" },
                "destination": { "namespace": ["db1"], "name": "v2" }
            })))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "message": "View does not exist: db1.absent",
                    "type": "NoSuchViewException",
                    "code": 404
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .rename_view(&src_ns, "absent", &src_ns, "v2")
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::NotFound(CatalogObject::View, _)),
            "{err:?}"
        );

        Mock::given(method("POST"))
            .and(path("/v1/views/rename"))
            .and(body_json(serde_json::json!({
                "source": { "namespace": ["db1"], "name": "v1" },
                "destination": { "namespace": ["db1"], "name": "existing" }
            })))
            .respond_with(ResponseTemplate::new(409).set_body_json(serde_json::json!({
                "error": {
                    "message": "View already exists: db1.existing",
                    "type": "AlreadyExistsException",
                    "code": 409
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .rename_view(&src_ns, "v1", &src_ns, "existing")
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::AlreadyExists(CatalogObject::View, _)),
            "{err:?}"
        );

        // 404 EntityNotFoundException -> NotFound(View) (case-insensitive, NOT NotSupported).
        Mock::given(method("POST"))
            .and(path("/v1/views/rename"))
            .and(body_json(serde_json::json!({
                "source": { "namespace": ["db1"], "name": "missing_entity" },
                "destination": { "namespace": ["db1"], "name": "v2" }
            })))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "message": "View missing_entity not found",
                    "type": "entitynotfoundexception",
                    "code": 404
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .rename_view(&src_ns, "missing_entity", &src_ns, "v2")
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::NotFound(CatalogObject::View, _)),
            "EntityNotFoundException expected NotFound(View), got {err:?}"
        );

        // Cross-namespace missing source namespace must NOT falsely blame destination_database.
        let missing_src = Namespace::try_from(vec!["missing_src".to_string()]).unwrap();
        Mock::given(method("POST"))
            .and(path("/v1/views/rename"))
            .and(body_json(serde_json::json!({
                "source": { "namespace": ["missing_src"], "name": "v1" },
                "destination": { "namespace": ["db2"], "name": "v2" }
            })))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "message": "Namespace does not exist: missing_src",
                    "type": "NoSuchNamespaceException",
                    "code": 404
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .rename_view(&missing_src, "v1", &dst_ns, "v2")
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::NotFound(CatalogObject::Namespace, ref ns_name) if ns_name == "missing_src"),
            "expected NotFound(Namespace, missing_src), got {err:?}"
        );

        // Structured 404 NoSuchWarehouseException must NOT be misclassified as NotSupported.
        Mock::given(method("POST"))
            .and(path("/v1/views/rename"))
            .and(body_json(serde_json::json!({
                "source": { "namespace": ["db1"], "name": "wh_missing" },
                "destination": { "namespace": ["db2"], "name": "v2" }
            })))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "message": "Warehouse does not exist",
                    "type": "NoSuchWarehouseException",
                    "code": 404
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .rename_view(&src_ns, "wh_missing", &dst_ns, "v2")
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::External(_)),
            "NoSuchWarehouseException expected External (not NotSupported), got {err:?}"
        );

        // HTTP 503 after server may have committed -> CommitStateUnknown.
        Mock::given(method("POST"))
            .and(path("/v1/views/rename"))
            .and(body_json(serde_json::json!({
                "source": { "namespace": ["db1"], "name": "v_503" },
                "destination": { "namespace": ["db2"], "name": "v2" }
            })))
            .respond_with(ResponseTemplate::new(503).set_body_json(serde_json::json!({
                "error": {
                    "message": "Service unavailable after commit",
                    "type": "ServiceUnavailableException",
                    "code": 503
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .rename_view(&src_ns, "v_503", &dst_ns, "v2")
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::CommitStateUnknown(_)),
            "HTTP 503 expected CommitStateUnknown, got {err:?}"
        );

        // /v1/config endpoints omission fails fast.
        let (_server, catalog) = mock_catalog_with_config(serde_json::json!({
            "overrides": {},
            "defaults": {},
            "endpoints": ["GET /v1/{prefix}/namespaces"]
        }))
        .await;
        let err = catalog
            .rename_view(&src_ns, "v1", &src_ns, "v2")
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::NotSupported(_)), "{err:?}");

        // Non-supporting server HTTP 404 (route not found), 405, 406, 501 -> NotSupported.
        for status in [404_u16, 405, 406, 501] {
            let (server, catalog) = mock_catalog_with_config(serde_json::json!({
                "overrides": {},
                "defaults": {}
            }))
            .await;
            Mock::given(method("POST"))
                .and(path("/v1/views/rename"))
                .respond_with(ResponseTemplate::new(status))
                .expect(1)
                .mount(&server)
                .await;
            let err = catalog
                .rename_view(&src_ns, "v1", &src_ns, "v2")
                .await
                .unwrap_err();
            assert!(
                matches!(err, CatalogError::NotSupported(_)),
                "status {status} expected NotSupported, got {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_register_view_success_and_errors() {
        let ns = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let metadata_location = "s3://bucket/warehouse/db1/v1/metadata/00001.metadata.json";

        // Success with prefix.
        let (server, catalog) = mock_catalog_with_config(serde_json::json!({
            "overrides": { "prefix": "cat1" },
            "defaults": {},
            "endpoints": ["POST /v1/{prefix}/namespaces/{namespace}/register-view"]
        }))
        .await;
        Mock::given(method("POST"))
            .and(path("/v1/cat1/namespaces/db1/register-view"))
            .and(body_json(serde_json::json!({
                "name": "v_reg",
                "metadata-location": metadata_location
            })))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(sample_view_load_response(
                    metadata_location,
                    "SELECT 42 AS id",
                )),
            )
            .expect(1)
            .mount(&server)
            .await;
        let status = catalog
            .register_iceberg_view(&ns, "v_reg", metadata_location)
            .await
            .unwrap();
        assert_eq!(status.name, "v_reg");
        match status.kind {
            TableKind::View {
                definition,
                columns,
                comment,
                properties,
                ..
            } => {
                assert_eq!(definition, "SELECT 42 AS id");
                assert_eq!(columns.len(), 1);
                assert_eq!(columns[0].name, "id");
                assert_eq!(comment.as_deref(), Some("registered view comment"));
                let props: HashMap<_, _> = properties.into_iter().collect();
                assert_eq!(
                    props.get(METADATA_LOCATION_KEY).map(String::as_str),
                    Some(metadata_location)
                );
                assert_eq!(
                    props.get("metadata.view-uuid").map(String::as_str),
                    Some("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
                );
                assert_eq!(
                    props.get("metadata.current-version-id").map(String::as_str),
                    Some("2")
                );
            }
            other => panic!("expected View, got {other:?}"),
        }

        // Supporting server errors: 404 NoSuchNamespaceException, 404 NotFoundException, 409 AlreadyExistsException.
        let (server, catalog) = mock_catalog_with_config(serde_json::json!({
            "overrides": {},
            "defaults": {}
        }))
        .await;
        Mock::given(method("POST"))
            .and(path("/v1/namespaces/db1/register-view"))
            .and(body_json(serde_json::json!({
                "name": "missing_ns_view",
                "metadata-location": metadata_location
            })))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "message": "Namespace does not exist: db1",
                    "type": "NoSuchNamespaceException",
                    "code": 404
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .register_iceberg_view(&ns, "missing_ns_view", metadata_location)
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::NotFound(CatalogObject::Namespace, _)),
            "{err:?}"
        );

        Mock::given(method("POST"))
            .and(path("/v1/namespaces/db1/register-view"))
            .and(body_json(serde_json::json!({
                "name": "missing_file_view",
                "metadata-location": metadata_location
            })))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "message": "File does not exist",
                    "type": "NotFoundException",
                    "code": 404
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .register_iceberg_view(&ns, "missing_file_view", metadata_location)
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::InvalidArgument(_)), "{err:?}");

        // 404 FileNotFoundException -> InvalidArgument (NOT NotSupported).
        Mock::given(method("POST"))
            .and(path("/v1/namespaces/db1/register-view"))
            .and(body_json(serde_json::json!({
                "name": "missing_file_fnf",
                "metadata-location": metadata_location
            })))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "message": "Metadata file not found",
                    "type": "FileNotFoundException",
                    "code": 404
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .register_iceberg_view(&ns, "missing_file_fnf", metadata_location)
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::InvalidArgument(_)),
            "FileNotFoundException expected InvalidArgument (not NotSupported), got {err:?}"
        );

        // 404 NoSuchWarehouseException -> External (NOT NotSupported).
        Mock::given(method("POST"))
            .and(path("/v1/namespaces/db1/register-view"))
            .and(body_json(serde_json::json!({
                "name": "missing_wh_view",
                "metadata-location": metadata_location
            })))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "message": "Warehouse does not exist",
                    "type": "NoSuchWarehouseException",
                    "code": 404
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .register_iceberg_view(&ns, "missing_wh_view", metadata_location)
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::External(_)),
            "NoSuchWarehouseException expected External (not NotSupported), got {err:?}"
        );

        // 404 EntityNotFoundException -> NotFound(Namespace) (NOT NotSupported).
        Mock::given(method("POST"))
            .and(path("/v1/namespaces/db1/register-view"))
            .and(body_json(serde_json::json!({
                "name": "missing_entity_ns",
                "metadata-location": metadata_location
            })))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "message": "Namespace db1 not found",
                    "type": "EntityNotFoundException",
                    "code": 404
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .register_iceberg_view(&ns, "missing_entity_ns", metadata_location)
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::NotFound(CatalogObject::Namespace, _)),
            "EntityNotFoundException expected NotFound(Namespace), got {err:?}"
        );

        Mock::given(method("POST"))
            .and(path("/v1/namespaces/db1/register-view"))
            .and(body_json(serde_json::json!({
                "name": "dup_view",
                "metadata-location": metadata_location
            })))
            .respond_with(ResponseTemplate::new(409).set_body_json(serde_json::json!({
                "error": {
                    "message": "View already exists: db1.dup_view",
                    "type": "AlreadyExistsException",
                    "code": 409
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .register_iceberg_view(&ns, "dup_view", metadata_location)
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::AlreadyExists(CatalogObject::View, _)),
            "{err:?}"
        );

        // /v1/config endpoints omission fails fast.
        let (_server, catalog) = mock_catalog_with_config(serde_json::json!({
            "overrides": {},
            "defaults": {},
            "endpoints": ["GET /v1/{prefix}/namespaces"]
        }))
        .await;
        let err = catalog
            .register_iceberg_view(&ns, "v_reg", metadata_location)
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::NotSupported(_)), "{err:?}");

        // Non-supporting server HTTP 404 (route not found), 405, 406, 501 -> NotSupported.
        for status in [404_u16, 405, 406, 501] {
            let (server, catalog) = mock_catalog_with_config(serde_json::json!({
                "overrides": {},
                "defaults": {}
            }))
            .await;
            Mock::given(method("POST"))
                .and(path("/v1/namespaces/db1/register-view"))
                .respond_with(ResponseTemplate::new(status))
                .expect(1)
                .mount(&server)
                .await;
            let err = catalog
                .register_iceberg_view(&ns, "v_reg", metadata_location)
                .await
                .unwrap_err();
            assert!(
                matches!(err, CatalogError::NotSupported(_)),
                "status {status} expected NotSupported, got {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_unregister_table_success_and_errors() {
        let ns = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let metadata_location = "s3://bucket/warehouse/db1/t1/metadata/00002.metadata.json";

        // Success with prefix: sends POST .../unregister (never DELETE) and clears S3 defaults cache.
        let (server, catalog) = mock_catalog_with_config(serde_json::json!({
            "overrides": { "prefix": "cat1" },
            "defaults": {},
            "endpoints": ["POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/unregister"]
        }))
        .await;
        catalog.table_s3_defaults.record(
            &ns,
            "t1",
            Some(&HashMap::from([(
                "s3.endpoint".to_string(),
                "http://minio:9000".to_string(),
            )])),
        );
        assert!(catalog.table_s3_defaults.get(&ns, "t1").is_some());

        Mock::given(method("POST"))
            .and(path("/v1/cat1/namespaces/db1/tables/t1/unregister"))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                sample_unregister_table_response(metadata_location, Some(999)),
            ))
            .expect(1)
            .mount(&server)
            .await;

        let unregistered = catalog.unregister_iceberg_table(&ns, "t1").await.unwrap();
        assert_eq!(unregistered.metadata_location, metadata_location);
        assert_eq!(unregistered.current_snapshot_id, Some(999));
        assert!(catalog.table_s3_defaults.get(&ns, "t1").is_none());

        // Supporting server 404 NoSuchTableException -> NotFound(Table).
        let (server, catalog) = mock_catalog_with_config(serde_json::json!({
            "overrides": {},
            "defaults": {}
        }))
        .await;
        Mock::given(method("POST"))
            .and(path("/v1/namespaces/db1/tables/missing/unregister"))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "message": "Table does not exist: db1.missing",
                    "type": "NoSuchTableException",
                    "code": 404
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .unregister_iceberg_table(&ns, "missing")
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::NotFound(CatalogObject::Table, _)),
            "{err:?}"
        );

        // Supporting server 404 EntityNotFoundException -> NotFound (NOT NotSupported).
        Mock::given(method("POST"))
            .and(path(
                "/v1/namespaces/db1/tables/missing%5Fentity/unregister",
            ))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "message": "Entity not found",
                    "type": "EntityNotFoundException",
                    "code": 404
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .unregister_iceberg_table(&ns, "missing_entity")
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::NotFound(CatalogObject::Table, _)),
            "EntityNotFoundException expected NotFound(Table), got {err:?}"
        );

        // Structured 404 NoSuchWarehouseException -> External (NOT NotSupported).
        Mock::given(method("POST"))
            .and(path("/v1/namespaces/db1/tables/missing%5Fwh/unregister"))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {
                    "message": "Warehouse does not exist",
                    "type": "NoSuchWarehouseException",
                    "code": 404
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        let err = catalog
            .unregister_iceberg_table(&ns, "missing_wh")
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::External(_)),
            "NoSuchWarehouseException expected External (not NotSupported), got {err:?}"
        );

        // /v1/config endpoints omission fails fast without sending POST or DELETE.
        let (_server, catalog) = mock_catalog_with_config(serde_json::json!({
            "overrides": {},
            "defaults": {},
            "endpoints": ["DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}"]
        }))
        .await;
        let err = catalog
            .unregister_iceberg_table(&ns, "t1")
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::NotSupported(_)), "{err:?}");

        // Non-supporting server HTTP 404 (route not found), 405, 406, 501 -> NotSupported (never falls back to DELETE).
        for status in [404_u16, 405, 406, 501] {
            let (server, catalog) = mock_catalog_with_config(serde_json::json!({
                "overrides": {},
                "defaults": {}
            }))
            .await;
            Mock::given(method("POST"))
                .and(path("/v1/namespaces/db1/tables/t1/unregister"))
                .respond_with(ResponseTemplate::new(status))
                .expect(1)
                .mount(&server)
                .await;
            let err = catalog
                .unregister_iceberg_table(&ns, "t1")
                .await
                .unwrap_err();
            assert!(
                matches!(err, CatalogError::NotSupported(_)),
                "status {status} expected NotSupported, got {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn custom_headers_sent_on_oauth_config_and_catalog_requests_with_layer_precedence() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/oauth/tokens"))
            .and(header("polaris-realm", "REALM_B"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "realm-b-tok",
                "token_type": "bearer",
                "expires_in": 3600
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .and(header("authorization", "Bearer realm-b-tok"))
            .and(header("polaris-realm", "REALM_B"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "defaults": {
                    "header.polaris-realm": "DEFAULT_REALM",
                    "header.X-From-Defaults": "default-val"
                },
                "overrides": {
                    "header.X-From-Overrides": "override-val",
                    "header.Authorization": "Bearer spoofed",
                    "header.Idempotency-Key": "static",
                    "属性配置": "value"
                }
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/namespaces/db1"))
            .and(header("authorization", "Bearer realm-b-tok"))
            .and(header("polaris-realm", "REALM_B"))
            .and(header("x-from-defaults", "default-val"))
            .and(header("x-from-overrides", "override-val"))
            .and(|req: &wiremock::Request| !req.headers.contains_key("idempotency-key"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "namespace": ["db1"],
                "properties": {}
            })))
            .expect(1)
            .mount(&server)
            .await;

        let oauth = crate::OAuthCatalogCredentials::try_new(crate::OAuthOptions {
            token_url: crate::resolve_oauth_token_url(&server.uri(), None).unwrap(),
            client_id: Some("cid".to_string()),
            client_secret: secrecy::SecretString::from("csec".to_string()),
            scope: Some("PRINCIPAL_ROLE:ALL".to_string()),
            audience: None,
            resource: None,
            headers: std::collections::BTreeMap::from([(
                "Polaris-Realm".to_string(),
                secrecy::SecretString::from("REALM_B".to_string()),
            )]),
        })
        .unwrap();
        let properties = HashMap::from([
            (REST_CATALOG_PROP_URI.to_string(), server.uri()),
            ("header.Polaris-Realm".to_string(), "REALM_B".to_string()),
        ]);
        let catalog = IcebergRestCatalogProvider::new(
            "polaris".to_string(),
            IcebergRestCatalogOptions {
                credentials: Arc::new(oauth),
                properties,
                sigv4: None,
                vended_credentials: false,
            },
        )
        .unwrap();
        let namespace = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let status = catalog.get_database(&namespace).await.unwrap();
        assert_eq!(status.database, vec!["db1".to_string()]);
    }

    #[tokio::test]
    async fn custom_headers_are_sensitive_even_with_unrecognized_names() {
        for (name, secret, echoed) in [
            ("X-Auth", "custom-auth-value", "custom-auth-value"),
            ("X-Auth", "Q9x", "Q9x"),
            ("Cookie", "session=Q9x", "Q9x"),
            ("X-Auth", "Bearer %51%39%78", "Q9x"),
            ("X-Auth", "Bearer %2551%2539%2578", "Q9x"),
            ("X-Auth", r#"Digest nonce="Q\9x""#, "Q9x"),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v1/config"))
                .and(header(name, secret))
                .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                    "error": {"code":400, "type":"BadRequest", "message":format!("invalid {echoed}")}
                })))
                .expect(1)
                .mount(&server)
                .await;
            let options = test_options(HashMap::from([
                ("uri".into(), server.uri()),
                (format!("Header.{name}"), secret.into()),
                ("属性配置".into(), "ignored".into()),
            ]));
            assert!(!format!("{options:?}").contains(secret));
            assert!(
                validate_custom_header(name, secret)
                    .unwrap()
                    .1
                    .is_sensitive()
            );
            let catalog = IcebergRestCatalogProvider::new("test".into(), options).unwrap();
            let error = catalog.resolved_catalog_config().await.unwrap_err();
            let message = error.to_string();
            assert!(!message.contains(echoed));
            assert!(message.contains("400"));
            assert_eq!(message.contains("invalid "), echoed == "custom-auth-value");
        }
    }

    #[tokio::test]
    async fn short_custom_headers_preserve_typed_catalog_errors() {
        let ctx = TestContext::new_with_properties(
            None,
            HashMap::from([("header.X-Auth".into(), "Q9x".into())]),
        )
        .await;
        Mock::given(method("GET"))
            .and(path("/v1/namespaces/db1/tables/t"))
            .and(header("x-auth", "Q9x"))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error": {"code":404, "type":"NoSuchTableException", "message":"missing for Q9x"}
            })))
            .mount(&ctx.server)
            .await;
        let ns = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let error = ctx
            .catalog
            .load_table_result(&ns, "t", None)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            CatalogError::NotFound(CatalogObject::Table, _)
        ));
        assert!(!error.to_string().contains("Q9x"));
    }

    #[test]
    fn custom_header_validation_rejects_reserved_invalid_and_duplicate_names() {
        for (key, value) in [
            ("header.Authorization", "Bearer tok"),
            ("header.Host", "evil.example.com"),
            ("header.User-Agent", "spoof"),
            ("header.IdEmPoTeNcY-Key", "static"),
            ("header.", "empty"),
            ("header.Bad Name", "val"),
            ("header.X-Good", "line1\r\nInjected: 1"),
        ] {
            let err = IcebergRestCatalogProvider::new(
                "test".to_string(),
                test_options(HashMap::from([
                    (
                        REST_CATALOG_PROP_URI.to_string(),
                        "http://localhost:8181".to_string(),
                    ),
                    (key.to_string(), value.to_string()),
                ])),
            );
            assert!(
                matches!(err, Err(CatalogError::InvalidArgument(_))),
                "expected InvalidArgument for {key}={value:?}"
            );
        }

        let access_delegation_err = validate_custom_headers(&std::collections::BTreeMap::from([(
            "X-Iceberg-Access-Delegation".to_string(),
            secrecy::SecretString::from("vended-credentials".to_string()),
        )]));
        assert!(matches!(
            access_delegation_err,
            Err(CatalogError::InvalidArgument(_))
        ));

        let dup = IcebergRestCatalogProvider::new(
            "test".to_string(),
            test_options(HashMap::from([
                (
                    REST_CATALOG_PROP_URI.to_string(),
                    "http://localhost:8181".to_string(),
                ),
                ("header.Polaris-Realm".to_string(), "A".to_string()),
                ("header.polaris-realm".to_string(), "B".to_string()),
            ])),
        );
        assert!(matches!(dup, Err(CatalogError::InvalidArgument(_))));
    }

    #[tokio::test]
    async fn test_drop_database_cascade_recursive_child_namespaces_and_purge_fallback() {
        let ctx = TestContext::new(Some("polaris")).await;
        let parent = Namespace::try_from(vec!["parent".to_string()]).unwrap();
        let child_encoded = "parent%1Fchild";

        // Listing children of `parent` returns `parent.child` plus an unrelated root namespace
        // that must be ignored.
        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces").as_str()))
            .and(query_param("parent", "parent"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "namespaces": [["parent", "child"], ["unrelated"]]
            })))
            .mount(&ctx.server)
            .await;

        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces").as_str()))
            .and(query_param("parent", "parent\x1Fchild"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "namespaces": []
            })))
            .mount(&ctx.server)
            .await;

        ctx.mock_get_json(
            &ctx.path(&format!("/namespaces/{child_encoded}/tables")),
            serde_json::json!({
                "identifiers": [
                    { "namespace": ["parent", "child"], "name": "t1" },
                    { "namespace": ["parent", "child"], "name": "t2" }
                ]
            }),
        )
        .await;

        // First table rejects purgeRequested=true with 403 (default Polaris behavior), then
        // succeeds on purgeRequested=false. Second table goes straight to purgeRequested=false.
        Mock::given(method("DELETE"))
            .and(path(
                ctx.path(&format!("/namespaces/{child_encoded}/tables/t1"))
                    .as_str(),
            ))
            .and(query_param("purgeRequested", "true"))
            .respond_with(ResponseTemplate::new(403).set_body_json(serde_json::json!({
                "error": {
                    "message": "Unable to purge entity: t1",
                    "type": "ForbiddenException",
                    "code": 403
                }
            })))
            .expect(1)
            .mount(&ctx.server)
            .await;
        Mock::given(method("DELETE"))
            .and(path(
                ctx.path(&format!("/namespaces/{child_encoded}/tables/t1"))
                    .as_str(),
            ))
            .and(query_param("purgeRequested", "false"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&ctx.server)
            .await;
        Mock::given(method("DELETE"))
            .and(path(
                ctx.path(&format!("/namespaces/{child_encoded}/tables/t2"))
                    .as_str(),
            ))
            .and(query_param("purgeRequested", "false"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&ctx.server)
            .await;

        ctx.mock_get_json(
            &ctx.path(&format!("/namespaces/{child_encoded}/views")),
            serde_json::json!({ "identifiers": [] }),
        )
        .await;
        Mock::given(method("DELETE"))
            .and(path(
                ctx.path(&format!("/namespaces/{child_encoded}")).as_str(),
            ))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&ctx.server)
            .await;

        ctx.mock_get_json(
            &ctx.path("/namespaces/parent/tables"),
            serde_json::json!({ "identifiers": [] }),
        )
        .await;
        ctx.mock_get_json(
            &ctx.path("/namespaces/parent/views"),
            serde_json::json!({ "identifiers": [] }),
        )
        .await;
        Mock::given(method("DELETE"))
            .and(path(ctx.path("/namespaces/parent").as_str()))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&ctx.server)
            .await;

        // Unrelated namespace must never be touched.
        Mock::given(method("DELETE"))
            .and(path(ctx.path("/namespaces/unrelated").as_str()))
            .respond_with(ResponseTemplate::new(204))
            .expect(0)
            .mount(&ctx.server)
            .await;

        ctx.catalog
            .drop_database(
                &parent,
                DropDatabaseOptions {
                    if_exists: false,
                    cascade: true,
                },
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_drop_database_cascade_preserves_genuine_403_on_table_drop() {
        let ctx = TestContext::new(Some("polaris")).await;
        let ns = Namespace::try_from(vec!["ns1".to_string()]).unwrap();

        Mock::given(method("GET"))
            .and(path(ctx.path("/namespaces").as_str()))
            .and(query_param("parent", "ns1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "namespaces": []
            })))
            .mount(&ctx.server)
            .await;
        ctx.mock_get_json(
            &ctx.path("/namespaces/ns1/tables"),
            serde_json::json!({
                "identifiers": [{ "namespace": ["ns1"], "name": "protected" }]
            }),
        )
        .await;
        Mock::given(method("DELETE"))
            .and(path(ctx.path("/namespaces/ns1/tables/protected").as_str()))
            .respond_with(ResponseTemplate::new(403).set_body_json(serde_json::json!({
                "error": {
                    "message": "Not authorized for TABLE_DROP",
                    "type": "ForbiddenException",
                    "code": 403
                }
            })))
            .expect(2)
            .mount(&ctx.server)
            .await;
        Mock::given(method("DELETE"))
            .and(path(ctx.path("/namespaces/ns1").as_str()))
            .respond_with(ResponseTemplate::new(204))
            .expect(0)
            .mount(&ctx.server)
            .await;

        let err = ctx
            .catalog
            .drop_database(
                &ns,
                DropDatabaseOptions {
                    if_exists: false,
                    cascade: true,
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::Forbidden(_)), "{err:?}");
    }
}
