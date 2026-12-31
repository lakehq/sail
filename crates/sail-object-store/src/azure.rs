// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use chrono::{DateTime, Local, NaiveDateTime, TimeZone};
use log::debug;
use object_store::azure::{AzureConfigKey, AzureCredential, MicrosoftAzure, MicrosoftAzureBuilder};
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
    ReqwestConnector,
};
use object_store::{ClientConfigKey, ClientOptions, CredentialProvider, RetryConfig};
use percent_encoding::percent_decode_str;
use reqwest::header::{AUTHORIZATION, HeaderValue};
use reqwest::{Certificate, NoProxy, Proxy};
use sail_common_datafusion::catalog::is_onelake_storage_host;
use serde::Deserialize;
use tokio::process::Command;
use url::Url;

const ONELAKE_STORAGE_RESOURCE: &str = "https://storage.azure.com";
const ONELAKE_STORAGE_SCOPE: &str = "https://storage.azure.com/.default";
const DEFAULT_AUTHORITY_HOST: &str = "https://login.microsoftonline.com";
const DEFAULT_IMDS_ENDPOINT: &str = "http://169.254.169.254/metadata/identity/oauth2/token";
const DEFAULT_REFRESH_MARGIN: Duration = Duration::from_secs(300);
const DEFAULT_OPAQUE_FILE_TOKEN_TTL: Duration = Duration::from_secs(60);
const DEFAULT_OPAQUE_REFRESHABLE_TOKEN_TTL: Duration = Duration::from_secs(300);
const TOKEN_REFRESH_FAILURE_BACKOFF: Duration = Duration::from_secs(5);
const TOKEN_HTTP_MAX_ATTEMPTS: usize = 3;
const TOKEN_HTTP_RETRY_BASE_BACKOFF: Duration = Duration::from_millis(100);
const AUTO_IMDS_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const AUTO_IMDS_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const EXPLICIT_TOKEN_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_AZURE_CLI_TIMEOUT: Duration = Duration::from_secs(30);

/// Returns whether `url` targets a Microsoft Fabric OneLake storage endpoint
/// (e.g. `onelake.dfs.fabric.microsoft.com`, `onelake.blob.fabric.microsoft.com`,
/// regional `*.dfs.fabric.microsoft.com`, or workspace-level Private Link
/// `{workspace}.z??.(onelake|dfs|blob).fabric.microsoft.com`).
pub fn is_onelake_url(url: &Url) -> bool {
    url.host_str().is_some_and(is_onelake_storage_host)
}

pub(crate) fn validate_onelake_port(port: Option<u16>) -> object_store::Result<()> {
    // Url already normalizes default HTTP(S) ports away.
    if port.is_some() {
        return Err(object_store::Error::NotSupported {
            source: "OneLake storage URLs do not support custom ports".into(),
        });
    }
    Ok(())
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct ParsedOneLakeUrl {
    pub(crate) account_name: String,
    pub(crate) container_name: String,
    pub(crate) endpoint: Option<String>,
}

fn percent_decode_component(raw: &str) -> object_store::Result<String> {
    percent_decode_str(raw)
        .decode_utf8()
        .map(|s| s.into_owned())
        .map_err(|e| object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: format!("invalid UTF-8 percent-encoding in OneLake container name: {e}").into(),
        })
}

/// Parses a OneLake URL (`abfs://`, `abfss://`, `wasb://`, `wasbs://`, `az://`, `https://`,
/// `http://`) into its account name, percent-decoded container (workspace) name, and optional
/// explicit endpoint (for workspace-level Private Link hosts).
///
/// Upstream `MicrosoftAzureBuilder::parse_url` keeps percent-encoded container names (e.g.
/// `Test%20Workspace`) verbatim and later re-encodes `%` into `%2520`, and rejects
/// workspace names containing `.`. Setting decoded `account_name` and `container_name` directly
/// avoids double-encoding and supports friendly Fabric workspace names.
pub(crate) fn parse_onelake_url(url: &Url) -> object_store::Result<ParsedOneLakeUrl> {
    validate_onelake_port(url.port())?;
    let host = url.host_str().ok_or_else(|| object_store::Error::Generic {
        store: "MicrosoftAzure",
        source: "OneLake URL missing host".into(),
    })?;
    let host_lower = host.to_ascii_lowercase();
    let endpoint_scheme = if url.scheme() == "http" {
        "http"
    } else {
        "https"
    };
    let labels: Vec<&str> = host_lower.split('.').collect();
    let (account_name, endpoint) = match labels.as_slice() {
        [account, "dfs" | "blob", "fabric", "microsoft", "com"] if !account.is_empty() => {
            (account.to_string(), None)
        }
        [
            workspace_id,
            zone,
            service @ ("onelake" | "dfs" | "blob"),
            "fabric",
            "microsoft",
            "com",
        ] if !workspace_id.is_empty()
            && zone.len() >= 2
            && zone.starts_with('z')
            && zone[1..].bytes().all(|b| b.is_ascii_alphanumeric()) =>
        {
            let account = format!("{workspace_id}.{zone}");
            let endpoint = match *service {
                // `MicrosoftAzure` speaks the Azure Blob Storage REST API; OneLake rejects
                // Blob API requests sent to `.dfs.fabric.microsoft.com` with HTTP 400
                // `IncorrectEndpointError`. Leaving `endpoint = None` with `use_fabric_endpoint`
                // directs `MicrosoftAzureBuilder` to `https://{workspace_id}.{zone}.blob.fabric.microsoft.com`.
                "dfs" | "blob" if endpoint_scheme == "https" => None,
                "dfs" | "blob" => Some(format!(
                    "{endpoint_scheme}://{workspace_id}.{zone}.blob.fabric.microsoft.com"
                )),
                _ => Some(format!("{endpoint_scheme}://{host}")),
            };
            (account, endpoint)
        }
        _ => {
            return Err(object_store::Error::Generic {
                store: "MicrosoftAzure",
                source: "unrecognized OneLake host in URL".into(),
            });
        }
    };

    let raw_container = match url.scheme() {
        "abfs" | "abfss" | "az" | "wasb" | "wasbs" => {
            if url.username().is_empty() {
                return Err(object_store::Error::Generic {
                    store: "MicrosoftAzure",
                    source: "OneLake URL missing workspace/container".into(),
                });
            }
            url.username()
        }
        "https" | "http" => url
            .path_segments()
            .and_then(|mut segments| segments.find(|s| !s.is_empty()))
            .ok_or_else(|| object_store::Error::Generic {
                store: "MicrosoftAzure",
                source: "OneLake HTTPS URL missing workspace/container path segment".into(),
            })?,
        _ => {
            return Err(object_store::Error::Generic {
                store: "MicrosoftAzure",
                source: "unsupported OneLake URL scheme".into(),
            });
        }
    };

    let container_name = percent_decode_component(raw_container)?;
    Ok(ParsedOneLakeUrl {
        account_name,
        container_name,
        endpoint,
    })
}

/// Applies parsed OneLake account, percent-decoded container, and Fabric endpoint settings
/// onto `builder` without calling `MicrosoftAzureBuilder::with_url` (which would re-parse
/// and overwrite `container_name` with the percent-encoded form).
pub(crate) fn apply_onelake_url(
    mut builder: MicrosoftAzureBuilder,
    url: &Url,
) -> object_store::Result<MicrosoftAzureBuilder> {
    let parsed = parse_onelake_url(url)?;
    builder = builder
        .with_account(parsed.account_name)
        .with_container_name(parsed.container_name)
        .with_use_fabric_endpoint(true);
    if let Some(endpoint) = builder.get_config_value(&AzureConfigKey::Endpoint) {
        // The upstream builder includes the full endpoint in URL parse errors.
        Url::parse(&endpoint).map_err(|e| object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: format!("invalid OneLake storage endpoint: {e}").into(),
        })?;
    } else if let Some(endpoint) = parsed.endpoint {
        builder = builder.with_endpoint(endpoint);
    }
    Ok(builder)
}

#[derive(Clone)]
struct CachedToken {
    token: String,
    credential: Arc<AzureCredential>,
    /// Static tokens have no refresh or expiry deadline.
    lifetime: Option<TokenLifetime>,
}

impl CachedToken {
    fn new(token: String, lifetime: Option<TokenLifetime>) -> Self {
        Self {
            credential: Arc::new(AzureCredential::BearerToken(token.clone())),
            token,
            lifetime,
        }
    }

    fn is_fresh(&self, now: Instant) -> bool {
        self.lifetime
            .is_none_or(|lifetime| now < lifetime.refresh_at)
    }
}

#[derive(Clone, Copy)]
struct TokenLifetime {
    refresh_at: Instant,
    expires_at: Instant,
}

impl TokenLifetime {
    fn new(now: Instant, ttl: Option<Duration>, refresh_margin: Duration) -> Self {
        // Treat unrepresentable lifetimes like opaque tokens with unknown expiry.
        let expires_at = ttl
            .and_then(|ttl| now.checked_add(ttl))
            .or_else(|| now.checked_add(DEFAULT_OPAQUE_REFRESHABLE_TOKEN_TTL))
            .unwrap_or(now);
        let margin = refresh_margin.min(expires_at.duration_since(now) / 2);
        Self {
            refresh_at: expires_at - margin,
            expires_at,
        }
    }

    fn defer_refresh(&mut self, now: Instant) -> bool {
        if now >= self.expires_at {
            return false;
        }
        self.refresh_at = now
            .checked_add(TOKEN_REFRESH_FAILURE_BACKOFF)
            .unwrap_or(self.expires_at)
            .min(self.expires_at);
        true
    }
}

struct AcquiredToken {
    token: String,
    /// Remaining lifetime from acquisition time, if known.
    ttl: Option<Duration>,
    /// Whether this token can be refreshed when expired or invalidated.
    refreshable: bool,
}

impl AcquiredToken {
    fn into_cached(self, refresh_margin: Duration) -> object_store::Result<CachedToken> {
        if self.token.trim().is_empty() {
            return Err(token_request_error(
                "OneLake token response was empty".into(),
                true,
            ));
        }
        if self.ttl == Some(Duration::ZERO) {
            return Err(token_request_error(
                "OneLake token is already expired".into(),
                true,
            ));
        }
        let lifetime = self
            .refreshable
            .then(|| TokenLifetime::new(Instant::now(), self.ttl, refresh_margin));
        Ok(CachedToken::new(self.token, lifetime))
    }
}

#[derive(Clone)]
enum ManagedIdentityAuth {
    Imds,
    IdentityHeader { header: String },
    MsiSecret { secret: String },
}

#[derive(Clone)]
struct ManagedIdentityConfig {
    endpoint: String,
    auth: ManagedIdentityAuth,
    client_id: Option<String>,
    object_id: Option<String>,
    msi_resource_id: Option<String>,
    client: reqwest::Client,
    retry_on_error: bool,
}

#[derive(Clone)]
struct AzureCliConfig {
    tenant_id: Option<String>,
    timeout: Duration,
}

#[derive(Clone)]
enum OneLakeTokenSource {
    StaticBearer(String),
    TokenFile(PathBuf),
    ClientSecret {
        client_id: String,
        client_secret: String,
        tenant_id: String,
        authority_host: String,
    },
    WorkloadIdentity {
        client_id: String,
        tenant_id: String,
        federated_token_file: PathBuf,
        authority_host: String,
    },
    FabricWorkload {
        service_url: String,
        workload_host: String,
        session_token: String,
        cluster_identifier: String,
    },
    ManagedIdentity(ManagedIdentityConfig),
    AzureCli(AzureCliConfig),
    AutoManagedIdentityThenCli {
        msi: ManagedIdentityConfig,
        cli: AzureCliConfig,
        /// Tracks whether IMDS has already failed so subsequent refreshes can prefer CLI
        /// without blocking on IMDS connect timeout every time.
        prefer_cli: Arc<Mutex<bool>>,
    },
}

impl Debug for OneLakeTokenSource {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::StaticBearer(_) => "StaticBearer",
            Self::TokenFile(_) => "TokenFile",
            Self::ClientSecret { .. } => "ClientSecret",
            Self::WorkloadIdentity { .. } => "WorkloadIdentity",
            Self::FabricWorkload { .. } => "FabricWorkload",
            Self::ManagedIdentity(_) => "ManagedIdentity",
            Self::AzureCli(_) => "AzureCli",
            Self::AutoManagedIdentityThenCli { .. } => "AutoManagedIdentityThenCli",
        })
    }
}

/// Dynamic Microsoft Entra bearer-token credential provider for OneLake storage and catalog
/// APIs with single-flight async refresh, JWT `exp` / OAuth expiry tracking, proactive refresh
/// before expiry, and redacted `Debug` output.
pub struct OneLakeCredentialProvider {
    source: OneLakeTokenSource,
    http_client: reqwest::Client,
    cache: Mutex<Option<CachedToken>>,
    refresh_lock: tokio::sync::Mutex<()>,
    refresh_margin: Duration,
}

impl Debug for OneLakeCredentialProvider {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OneLakeCredentialProvider")
            .field("source", &self.source)
            .field("refresh_margin", &self.refresh_margin)
            .finish()
    }
}

fn utf8_env(
    vars: impl IntoIterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
) -> impl Iterator<Item = (String, String)> {
    vars.into_iter()
        .filter_map(|(key, value)| Some((key.into_string().ok()?, value.into_string().ok()?)))
}

fn env_var(env: &HashMap<String, String>, keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Some(val) = env.get(*key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

fn parse_env_bool(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on" | "y"
    )
}

fn validate_token_endpoint(endpoint: &str, authority: bool) -> object_store::Result<()> {
    let valid = Url::parse(endpoint).is_ok_and(|url| {
        // Only the in-process HTTP fixtures run without TLS. IMDS and MSI use
        // their own endpoint configuration, independent of OAuth authorities.
        let test_server = cfg!(test)
            && url.scheme() == "http"
            && matches!(url.host(), Some(url::Host::Ipv4(ip)) if ip.is_loopback());
        (url.scheme() == "https" || test_server)
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none()
            && (!authority || url.query().is_none())
    });
    if !valid {
        return Err(object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: "OneLake OAuth authority or Fabric token service must be a valid HTTPS URL"
                .into(),
        });
    }
    Ok(())
}

fn is_host_local_endpoint(endpoint: &str) -> bool {
    let Ok(url) = Url::parse(endpoint) else {
        return false;
    };
    match url.host() {
        Some(url::Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => ip.is_loopback() || ip.is_link_local(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

fn build_http_client(
    timeout: Duration,
    connect_timeout: Option<Duration>,
    env: Option<&HashMap<String, String>>,
    bypass_proxy: bool,
) -> object_store::Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout);
    if let Some(ct) = connect_timeout {
        builder = builder.connect_timeout(ct);
    }
    if bypass_proxy {
        // Host-local metadata services (e.g. Azure IMDS 169.254.169.254) must never be
        // routed through outbound HTTP proxies.
        builder = builder.no_proxy();
    }
    if let Some(env) = env {
        if !bypass_proxy && let Some(proxy_url) = env_var(env, &["AZURE_PROXY_URL", "PROXY_URL"]) {
            let mut proxy = Proxy::all(&proxy_url).map_err(|e| object_store::Error::Generic {
                store: "MicrosoftAzure",
                source: format!("invalid OneLake token proxy URL: {}", e.without_url()).into(),
            })?;
            if let Some(excludes) =
                env_var(env, &["AZURE_PROXY_EXCLUDES", "PROXY_EXCLUDES", "NO_PROXY"])
            {
                proxy = proxy.no_proxy(NoProxy::from_string(&excludes));
            }
            builder = builder.proxy(proxy);
        }
        if let Some(ca_pem) = env_var(env, &["AZURE_PROXY_CA_CERTIFICATE", "PROXY_CA_CERTIFICATE"])
        {
            let cert = Certificate::from_pem(ca_pem.as_bytes()).map_err(|e| {
                object_store::Error::Generic {
                    store: "MicrosoftAzure",
                    source: format!(
                        "invalid OneLake token proxy CA certificate: {}",
                        e.without_url()
                    )
                    .into(),
                }
            })?;
            builder = builder.add_root_certificate(cert);
        }
        if env_var(
            env,
            &[
                "AZURE_ALLOW_INVALID_CERTIFICATES",
                "ALLOW_INVALID_CERTIFICATES",
            ],
        )
        .is_some_and(|v| parse_env_bool(&v))
        {
            builder = builder.danger_accept_invalid_certs(true);
        }
    }
    builder.build().map_err(|e| object_store::Error::Generic {
        store: "MicrosoftAzure",
        source: format!(
            "failed to build OneLake token HTTP client: {}",
            e.without_url()
        )
        .into(),
    })
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct TransientTokenError(String);

fn token_request_error(message: String, transient: bool) -> object_store::Error {
    object_store::Error::Generic {
        store: "MicrosoftAzure",
        source: if transient {
            TransientTokenError(message).into()
        } else {
            message.into()
        },
    }
}

fn is_transient_token_error(err: &object_store::Error) -> bool {
    matches!(err, object_store::Error::Generic { source, .. } if source.is::<TransientTokenError>())
}

async fn send_token_request_with_retry<F>(
    build_req: F,
    max_attempts: usize,
    context: &'static str,
) -> object_store::Result<String>
where
    F: Fn() -> reqwest::RequestBuilder,
{
    let attempts = max_attempts.max(1);
    for attempt in 0..attempts {
        match build_req().send().await {
            Ok(resp) => {
                let status = resp.status();
                let is_retryable_status = status == reqwest::StatusCode::REQUEST_TIMEOUT
                    || status == reqwest::StatusCode::TOO_MANY_REQUESTS
                    || status.is_server_error();
                if is_retryable_status && attempt + 1 < attempts {
                    tokio::time::sleep(TOKEN_HTTP_RETRY_BASE_BACKOFF * (1u32 << attempt)).await;
                    continue;
                }
                // Error bodies may echo credentials or tenant identifiers.
                if !status.is_success() {
                    return Err(token_request_error(
                        format!("{context} returned HTTP {status}"),
                        is_retryable_status,
                    ));
                }
                return resp.text().await.map_err(|err| {
                    token_request_error(
                        format!("{context} response read failed: {}", err.without_url()),
                        true,
                    )
                });
            }
            Err(err) => {
                let retryable_err = err.is_connect() || err.is_timeout();
                if retryable_err && attempt + 1 < attempts {
                    tokio::time::sleep(TOKEN_HTTP_RETRY_BASE_BACKOFF * (1u32 << attempt)).await;
                    continue;
                }
                return Err(token_request_error(
                    format!("{context} failed: {}", err.without_url()),
                    retryable_err,
                ));
            }
        }
    }
    unreachable!("max_attempts >= 1")
}

fn msi_config_from_env(
    env: &HashMap<String, String>,
    fast_auto_timeout: bool,
) -> object_store::Result<(ManagedIdentityConfig, bool)> {
    let client_id = env_var(env, &["AZURE_STORAGE_CLIENT_ID", "AZURE_CLIENT_ID"]);
    let object_id = env_var(env, &["AZURE_OBJECT_ID"]);
    let msi_resource_id = env_var(env, &["AZURE_MSI_RESOURCE_ID"]);

    if let (Some(endpoint), Some(header)) = (
        env_var(env, &["IDENTITY_ENDPOINT", "AZURE_IDENTITY_ENDPOINT"]),
        env_var(env, &["IDENTITY_HEADER", "AZURE_IDENTITY_HEADER"]),
    ) {
        let client = build_http_client(
            EXPLICIT_TOKEN_REQUEST_TIMEOUT,
            Some(EXPLICIT_TOKEN_REQUEST_TIMEOUT),
            Some(env),
            is_host_local_endpoint(&endpoint),
        )?;
        return Ok((
            ManagedIdentityConfig {
                endpoint,
                auth: ManagedIdentityAuth::IdentityHeader { header },
                client_id,
                object_id,
                msi_resource_id,
                client,
                retry_on_error: true,
            },
            true,
        ));
    }

    if let (Some(endpoint), Some(secret)) = (
        env_var(env, &["MSI_ENDPOINT"]),
        env_var(env, &["MSI_SECRET"]),
    ) {
        let client = build_http_client(
            EXPLICIT_TOKEN_REQUEST_TIMEOUT,
            Some(EXPLICIT_TOKEN_REQUEST_TIMEOUT),
            Some(env),
            is_host_local_endpoint(&endpoint),
        )?;
        return Ok((
            ManagedIdentityConfig {
                endpoint,
                auth: ManagedIdentityAuth::MsiSecret { secret },
                client_id,
                object_id,
                msi_resource_id,
                client,
                retry_on_error: true,
            },
            true,
        ));
    }

    let explicit_imds = env_var(
        env,
        &[
            "IDENTITY_ENDPOINT",
            "AZURE_MSI_ENDPOINT",
            "AZURE_IDENTITY_ENDPOINT",
            "AZURE_IMDS_ENDPOINT",
        ],
    );
    let is_explicit = explicit_imds.is_some();
    let endpoint = explicit_imds.unwrap_or_else(|| DEFAULT_IMDS_ENDPOINT.to_string());
    let fast_auto = fast_auto_timeout && !is_explicit;
    let (connect_timeout, request_timeout) = if fast_auto {
        (AUTO_IMDS_CONNECT_TIMEOUT, AUTO_IMDS_REQUEST_TIMEOUT)
    } else {
        (
            EXPLICIT_TOKEN_REQUEST_TIMEOUT,
            EXPLICIT_TOKEN_REQUEST_TIMEOUT,
        )
    };
    let client = build_http_client(request_timeout, Some(connect_timeout), Some(env), true)?;
    Ok((
        ManagedIdentityConfig {
            endpoint,
            auth: ManagedIdentityAuth::Imds,
            client_id,
            object_id,
            msi_resource_id,
            client,
            retry_on_error: !fast_auto,
        },
        is_explicit,
    ))
}

impl OneLakeCredentialProvider {
    /// Builds a dynamic OneLake credential provider from the current process environment.
    ///
    /// OneLake requires Microsoft Entra bearer tokens; storage account keys
    /// (`AZURE_STORAGE_ACCOUNT_KEY`) and static account SAS keys (`AZURE_STORAGE_SAS_KEY`)
    /// are intentionally ignored so unrelated Azure Storage environment variables do not
    /// break OneLake authentication.
    pub fn from_env() -> object_store::Result<Self> {
        let env = utf8_env(std::env::vars_os()).collect();
        Self::from_env_map(&env)
    }

    /// Creates a credential provider from a static bearer token (useful for explicit catalog
    /// bearer token configuration and tests).
    pub fn from_static_token(token: String) -> object_store::Result<Self> {
        let http_client = build_http_client(EXPLICIT_TOKEN_REQUEST_TIMEOUT, None, None, false)?;
        Ok(Self {
            source: OneLakeTokenSource::StaticBearer(token),
            http_client,
            cache: Mutex::new(None),
            refresh_lock: tokio::sync::Mutex::new(()),
            refresh_margin: DEFAULT_REFRESH_MARGIN,
        })
    }

    fn from_env_map(env: &HashMap<String, String>) -> object_store::Result<Self> {
        let authority_host = env_var(
            env,
            &["AZURE_STORAGE_AUTHORITY_HOST", "AZURE_AUTHORITY_HOST"],
        )
        .unwrap_or_else(|| DEFAULT_AUTHORITY_HOST.to_string())
        .trim_end_matches('/')
        .to_string();

        let client_id = env_var(env, &["AZURE_STORAGE_CLIENT_ID", "AZURE_CLIENT_ID"]);
        let client_secret = env_var(env, &["AZURE_STORAGE_CLIENT_SECRET", "AZURE_CLIENT_SECRET"]);
        let tenant_id = env_var(
            env,
            &[
                "AZURE_STORAGE_TENANT_ID",
                "AZURE_STORAGE_AUTHORITY_ID",
                "AZURE_TENANT_ID",
                "AZURE_AUTHORITY_ID",
            ],
        );
        let federated_token_file = env_var(env, &["AZURE_FEDERATED_TOKEN_FILE"]).map(PathBuf::from);
        let token_file = env_var(
            env,
            &["AZURE_STORAGE_TOKEN_FILE", "AZURE_ACCESS_TOKEN_FILE"],
        )
        .map(PathBuf::from);
        let bearer_token = env_var(env, &["AZURE_STORAGE_TOKEN", "AZURE_ACCESS_TOKEN"]);
        let use_azure_cli = env_var(env, &["AZURE_STORAGE_USE_AZURE_CLI", "AZURE_USE_AZURE_CLI"])
            .map(|v| parse_env_bool(&v));

        let fabric_source = || {
            let service_url = env_var(
                env,
                &["AZURE_FABRIC_TOKEN_SERVICE_URL", "FABRIC_TOKEN_SERVICE_URL"],
            )?;
            let workload_host = env_var(
                env,
                &[
                    "AZURE_FABRIC_WORKLOAD_HOST",
                    "FABRIC_WORKLOAD_HOST",
                    "AZURE_FABRIC_HOST",
                ],
            )?;
            let session_token =
                env_var(env, &["AZURE_FABRIC_SESSION_TOKEN", "FABRIC_SESSION_TOKEN"])?;
            let cluster_identifier = env_var(
                env,
                &[
                    "AZURE_FABRIC_CLUSTER_IDENTIFIER",
                    "FABRIC_CLUSTER_IDENTIFIER",
                    "AZURE_FABRIC_CLUSTER_ID",
                ],
            )?;
            Some(OneLakeTokenSource::FabricWorkload {
                service_url,
                workload_host,
                session_token,
                cluster_identifier,
            })
        };

        let credential_type = env_var(
            env,
            &["AZURE_STORAGE_CREDENTIAL_TYPE", "AZURE_CREDENTIAL_TYPE"],
        )
        .map(|s| s.to_ascii_lowercase());

        let mut initial_token = None;
        let source = match credential_type.as_deref() {
            Some("bearer_token" | "token") => {
                let token = bearer_token.ok_or_else(|| object_store::Error::Generic {
                    store: "MicrosoftAzure",
                    source: "AZURE_CREDENTIAL_TYPE=bearer_token requires AZURE_STORAGE_TOKEN or AZURE_ACCESS_TOKEN".into(),
                })?;
                OneLakeTokenSource::StaticBearer(token)
            }
            Some("token_file") => {
                let path = token_file.ok_or_else(|| object_store::Error::Generic {
                    store: "MicrosoftAzure",
                    source: "AZURE_CREDENTIAL_TYPE=token_file requires AZURE_STORAGE_TOKEN_FILE or AZURE_ACCESS_TOKEN_FILE".into(),
                })?;
                OneLakeTokenSource::TokenFile(path)
            }
            Some("client_secret") => {
                let (Some(client_id), Some(client_secret), Some(tenant_id)) =
                    (client_id, client_secret, tenant_id)
                else {
                    return Err(object_store::Error::Generic {
                        store: "MicrosoftAzure",
                        source: "AZURE_CREDENTIAL_TYPE=client_secret requires AZURE_CLIENT_ID, AZURE_CLIENT_SECRET, and AZURE_TENANT_ID".into(),
                    });
                };
                OneLakeTokenSource::ClientSecret {
                    client_id,
                    client_secret,
                    tenant_id,
                    authority_host,
                }
            }
            Some("workload_identity") => {
                let (Some(client_id), Some(tenant_id), Some(federated_token_file)) =
                    (client_id, tenant_id, federated_token_file)
                else {
                    return Err(object_store::Error::Generic {
                        store: "MicrosoftAzure",
                        source: "AZURE_CREDENTIAL_TYPE=workload_identity requires AZURE_CLIENT_ID, AZURE_TENANT_ID, and AZURE_FEDERATED_TOKEN_FILE".into(),
                    });
                };
                OneLakeTokenSource::WorkloadIdentity {
                    client_id,
                    tenant_id,
                    federated_token_file,
                    authority_host,
                }
            }
            Some("fabric" | "fabric_workload") => fabric_source().ok_or_else(|| {
                object_store::Error::Generic {
                    store: "MicrosoftAzure",
                    source: "AZURE_CREDENTIAL_TYPE=fabric requires AZURE_FABRIC_TOKEN_SERVICE_URL, AZURE_FABRIC_WORKLOAD_HOST, AZURE_FABRIC_SESSION_TOKEN, and AZURE_FABRIC_CLUSTER_IDENTIFIER".into(),
                }
            })?,
            Some("azure_cli" | "cli") => OneLakeTokenSource::AzureCli(AzureCliConfig {
                tenant_id,
                timeout: DEFAULT_AZURE_CLI_TIMEOUT,
            }),
            Some("managed_identity" | "msi" | "imds") => {
                let (msi, _) = msi_config_from_env(env, false)?;
                OneLakeTokenSource::ManagedIdentity(msi)
            }
            Some("auto") | None => {
                if let Some(fabric) = fabric_source() {
                    // Like the Azure builder, use a fresh supplied token until Fabric needs
                    // to refresh it. A rejected token must not be reused after invalidation.
                    if let Some(token) = bearer_token
                        && let Some(ttl) = jwt_remaining_ttl(&token, SystemTime::now())
                        && ttl > DEFAULT_REFRESH_MARGIN
                        && let Some(expires_at) = Instant::now().checked_add(ttl)
                    {
                        let lifetime = TokenLifetime {
                            refresh_at: expires_at - DEFAULT_REFRESH_MARGIN,
                            expires_at,
                        };
                        initial_token = Some(CachedToken::new(token, Some(lifetime)));
                    }
                    fabric
                } else if let Some(path) = token_file {
                    OneLakeTokenSource::TokenFile(path)
                } else if let Some(token) = bearer_token {
                    OneLakeTokenSource::StaticBearer(token)
                } else if let (Some(client_id), Some(tenant_id), Some(federated_token_file)) =
                    (client_id.clone(), tenant_id.clone(), federated_token_file)
                {
                    OneLakeTokenSource::WorkloadIdentity {
                        client_id,
                        tenant_id,
                        federated_token_file,
                        authority_host,
                    }
                } else if let (Some(client_id), Some(client_secret), Some(tenant_id)) =
                    (client_id, client_secret, tenant_id.clone())
                {
                    OneLakeTokenSource::ClientSecret {
                        client_id,
                        client_secret,
                        tenant_id,
                        authority_host,
                    }
                } else if use_azure_cli == Some(true) {
                    OneLakeTokenSource::AzureCli(AzureCliConfig {
                        tenant_id,
                        timeout: DEFAULT_AZURE_CLI_TIMEOUT,
                    })
                } else {
                    let (msi, is_explicit) = msi_config_from_env(env, true)?;
                    if is_explicit || use_azure_cli == Some(false) {
                        OneLakeTokenSource::ManagedIdentity(msi)
                    } else {
                        OneLakeTokenSource::AutoManagedIdentityThenCli {
                            msi,
                            cli: AzureCliConfig {
                                tenant_id,
                                timeout: DEFAULT_AZURE_CLI_TIMEOUT,
                            },
                            prefer_cli: Arc::new(Mutex::new(false)),
                        }
                    }
                }
            }
            Some(_) => {
                return Err(object_store::Error::Generic {
                    store: "MicrosoftAzure",
                    source: "unsupported AZURE_CREDENTIAL_TYPE for OneLake (OneLake requires Microsoft Entra bearer token authentication)"
                    .into(),
                });
            }
        };

        match &source {
            OneLakeTokenSource::ClientSecret { authority_host, .. }
            | OneLakeTokenSource::WorkloadIdentity { authority_host, .. } => {
                validate_token_endpoint(authority_host, true)?;
            }
            OneLakeTokenSource::FabricWorkload { service_url, .. } => {
                validate_token_endpoint(service_url, false)?;
            }
            _ => {}
        }
        let http_client =
            build_http_client(EXPLICIT_TOKEN_REQUEST_TIMEOUT, None, Some(env), false)?;
        Ok(Self {
            source,
            http_client,
            cache: Mutex::new(initial_token),
            refresh_lock: tokio::sync::Mutex::new(()),
            refresh_margin: DEFAULT_REFRESH_MARGIN,
        })
    }

    /// Invalidates any cached bearer token so the next request fetches a fresh token.
    pub fn invalidate(&self) {
        if let Ok(mut guard) = self.cache.lock() {
            *guard = None;
        }
    }

    /// Invalidates the cached bearer token only if it matches `rejected`, avoiding races
    /// where a stale 401 clears a token already refreshed by another task.
    pub fn invalidate_if_matching(&self, rejected: &str) {
        if let Ok(mut guard) = self.cache.lock()
            && guard.as_ref().is_some_and(|c| c.token == rejected)
        {
            *guard = None;
        }
    }

    /// Returns a fresh Microsoft Entra bearer token for OneLake, transparently refreshing
    /// before expiry with single-flight deduplication across concurrent callers.
    pub async fn get_bearer_token(&self) -> object_store::Result<String> {
        let cached = self.get_or_refresh_cached_token().await?;
        Ok(cached.token)
    }

    async fn get_or_refresh_cached_token(&self) -> object_store::Result<CachedToken> {
        let now = Instant::now();
        if let Ok(guard) = self.cache.lock()
            && let Some(cached) = guard.as_ref()
            && cached.is_fresh(now)
        {
            return Ok(cached.clone());
        }

        let _refresh_guard = self.refresh_lock.lock().await;

        // Re-check after acquiring the single-flight lock so concurrent waiters reuse
        // the token just fetched by the leading caller.
        let now = Instant::now();
        if let Ok(guard) = self.cache.lock()
            && let Some(cached) = guard.as_ref()
            && cached.is_fresh(now)
        {
            return Ok(cached.clone());
        }

        let refreshed = self
            .acquire_token()
            .await
            .and_then(|token| token.into_cached(self.refresh_margin));
        let entry = match refreshed {
            Ok(entry) => entry,
            Err(err) => {
                // A 401 may have evicted the token while the refresh was in flight.
                if is_transient_token_error(&err)
                    && let Ok(mut guard) = self.cache.lock()
                    && let Some(cached) = guard.as_mut()
                    && let Some(lifetime) = cached.lifetime.as_mut()
                    && lifetime.defer_refresh(Instant::now())
                {
                    debug!("OneLake token refresh deferred after a transient failure");
                    return Ok(cached.clone());
                }
                return Err(err);
            }
        };
        if let Ok(mut guard) = self.cache.lock() {
            *guard = Some(entry.clone());
        }
        Ok(entry)
    }

    async fn acquire_token(&self) -> object_store::Result<AcquiredToken> {
        match &self.source {
            OneLakeTokenSource::StaticBearer(token) => Ok(AcquiredToken {
                token: token.clone(),
                ttl: None,
                refreshable: false,
            }),
            OneLakeTokenSource::TokenFile(path) => acquire_token_from_file(path).await,
            OneLakeTokenSource::ClientSecret {
                client_id,
                client_secret,
                tenant_id,
                authority_host,
            } => {
                acquire_oauth2_client_secret_token(
                    &self.http_client,
                    authority_host,
                    tenant_id,
                    client_id,
                    client_secret,
                )
                .await
            }
            OneLakeTokenSource::WorkloadIdentity {
                client_id,
                tenant_id,
                federated_token_file,
                authority_host,
            } => {
                acquire_workload_identity_token(
                    &self.http_client,
                    authority_host,
                    tenant_id,
                    client_id,
                    federated_token_file,
                )
                .await
            }
            OneLakeTokenSource::FabricWorkload {
                service_url,
                workload_host,
                session_token,
                cluster_identifier,
            } => {
                acquire_fabric_workload_token(
                    &self.http_client,
                    service_url,
                    workload_host,
                    session_token,
                    cluster_identifier,
                )
                .await
            }
            OneLakeTokenSource::ManagedIdentity(cfg) => acquire_managed_identity_token(cfg).await,
            OneLakeTokenSource::AzureCli(cfg) => acquire_azure_cli_token(cfg).await,
            OneLakeTokenSource::AutoManagedIdentityThenCli {
                msi,
                cli,
                prefer_cli,
            } => {
                let try_cli_first = prefer_cli.lock().map(|g| *g).unwrap_or(false);
                if try_cli_first {
                    match acquire_azure_cli_token(cli).await {
                        Ok(token) => return Ok(token),
                        Err(cli_err) => {
                            debug!("OneLake Azure CLI token refresh failed, retrying IMDS");
                            match acquire_managed_identity_token(msi).await {
                                Ok(token) => {
                                    if let Ok(mut g) = prefer_cli.lock() {
                                        *g = false;
                                    }
                                    return Ok(token);
                                }
                                Err(msi_err) => {
                                    return Err(token_request_error(
                                        format!(
                                            "failed to acquire OneLake Entra token via Azure CLI ({cli_err}) or Managed Identity ({msi_err})"
                                        ),
                                        is_transient_token_error(&cli_err)
                                            || is_transient_token_error(&msi_err),
                                    ));
                                }
                            }
                        }
                    }
                }
                match acquire_managed_identity_token(msi).await {
                    Ok(token) => Ok(token),
                    Err(msi_err) => {
                        debug!(
                            "OneLake Managed Identity token fetch failed, falling back to Azure CLI"
                        );
                        match acquire_azure_cli_token(cli).await {
                            Ok(token) => {
                                if let Ok(mut g) = prefer_cli.lock() {
                                    *g = true;
                                }
                                Ok(token)
                            }
                            Err(cli_err) => Err(token_request_error(
                                format!(
                                    "failed to acquire OneLake Entra token via Managed Identity ({msi_err}) or Azure CLI ({cli_err})"
                                ),
                                is_transient_token_error(&msi_err)
                                    || is_transient_token_error(&cli_err),
                            )),
                        }
                    }
                }
            }
        }
    }
}

#[async_trait]
impl CredentialProvider for OneLakeCredentialProvider {
    type Credential = AzureCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<Self::Credential>> {
        let cached = self.get_or_refresh_cached_token().await?;
        Ok(cached.credential)
    }
}

/// Extracts the remaining lifetime of a JWT from its `exp` claim, if the token is a
/// valid 3-segment JWT carrying a numeric `exp` Unix timestamp.
pub(crate) fn jwt_remaining_ttl(token: &str, now: SystemTime) -> Option<Duration> {
    let mut parts = token.split('.');
    let _header = parts.next()?;
    let payload_b64 = parts.next()?;
    let _sig = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let payload_bytes = URL_SAFE_NO_PAD
        .decode(payload_b64)
        .or_else(|_| URL_SAFE.decode(payload_b64))
        .ok()?;
    let payload: serde_json::Value = serde_json::from_slice(&payload_bytes).ok()?;
    let exp_secs = payload.get("exp").and_then(|v| {
        v.as_u64()
            .or_else(|| v.as_f64().filter(|f| *f >= 0.0).map(|f| f as u64))
    })?;
    let expiry = UNIX_EPOCH.checked_add(Duration::from_secs(exp_secs))?;
    Some(expiry.duration_since(now).unwrap_or(Duration::ZERO))
}

fn ttl_from_unix_secs(expires_on_secs: u64, now: SystemTime) -> Option<Duration> {
    let expiry = UNIX_EPOCH.checked_add(Duration::from_secs(expires_on_secs))?;
    Some(expiry.duration_since(now).unwrap_or(Duration::ZERO))
}

#[derive(Deserialize)]
struct OAuthTokenResponse {
    access_token: String,
    #[serde(default)]
    expires_in: Option<serde_json::Value>,
    #[serde(default)]
    expires_on: Option<serde_json::Value>,
}

fn parse_json_u64(value: &serde_json::Value) -> Option<u64> {
    value
        .as_u64()
        .or_else(|| value.as_str().and_then(|s| s.trim().parse::<u64>().ok()))
}

fn extract_oauth_ttl(resp: &OAuthTokenResponse, now: SystemTime) -> Option<Duration> {
    if let Some(ttl) = resp
        .expires_on
        .as_ref()
        .and_then(parse_json_u64)
        .and_then(|secs| ttl_from_unix_secs(secs, now))
    {
        return Some(ttl);
    }
    if let Some(secs) = resp.expires_in.as_ref().and_then(parse_json_u64) {
        return Some(Duration::from_secs(secs));
    }
    jwt_remaining_ttl(&resp.access_token, now)
}

async fn read_token_file(path: &Path, description: &str) -> object_store::Result<String> {
    // Rotation can briefly leave the file missing or empty.
    let raw = tokio::fs::read_to_string(path).await.map_err(|e| {
        token_request_error(
            format!("failed to read {description}: {}", e.kind()),
            e.kind() == std::io::ErrorKind::NotFound,
        )
    })?;
    let token = raw.trim();
    if token.is_empty() {
        return Err(token_request_error(format!("{description} is empty"), true));
    }
    Ok(token.to_owned())
}

async fn acquire_token_from_file(path: &Path) -> object_store::Result<AcquiredToken> {
    let token = read_token_file(path, "OneLake token file").await?;
    let ttl = jwt_remaining_ttl(&token, SystemTime::now()).or(Some(DEFAULT_OPAQUE_FILE_TOKEN_TTL));
    Ok(AcquiredToken {
        token,
        ttl,
        refreshable: true,
    })
}

async fn acquire_oauth2_client_secret_token(
    client: &reqwest::Client,
    authority_host: &str,
    tenant_id: &str,
    client_id: &str,
    client_secret: &str,
) -> object_store::Result<AcquiredToken> {
    let url = format!("{authority_host}/{tenant_id}/oauth2/v2.0/token");
    let form = [
        ("grant_type", "client_credentials"),
        ("client_id", client_id),
        ("client_secret", client_secret),
        ("scope", ONELAKE_STORAGE_SCOPE),
    ];
    let body = send_token_request_with_retry(
        || client.post(&url).form(&form),
        TOKEN_HTTP_MAX_ATTEMPTS,
        "OneLake OAuth2 client_secret token request",
    )
    .await?;
    let parsed: OAuthTokenResponse =
        serde_json::from_str(&body).map_err(|_| object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: "invalid OneLake OAuth2 token response JSON".into(),
        })?;
    let ttl = extract_oauth_ttl(&parsed, SystemTime::now());
    Ok(AcquiredToken {
        token: parsed.access_token,
        ttl,
        refreshable: true,
    })
}

async fn acquire_workload_identity_token(
    client: &reqwest::Client,
    authority_host: &str,
    tenant_id: &str,
    client_id: &str,
    federated_token_file: &Path,
) -> object_store::Result<AcquiredToken> {
    let assertion = read_token_file(federated_token_file, "Azure federated token file").await?;
    let url = format!("{authority_host}/{tenant_id}/oauth2/v2.0/token");
    let form = [
        ("grant_type", "client_credentials"),
        ("client_id", client_id),
        (
            "client_assertion_type",
            "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
        ),
        ("client_assertion", assertion.as_str()),
        ("scope", ONELAKE_STORAGE_SCOPE),
    ];
    let body = send_token_request_with_retry(
        || client.post(&url).form(&form),
        TOKEN_HTTP_MAX_ATTEMPTS,
        "OneLake workload identity token request",
    )
    .await?;
    let parsed: OAuthTokenResponse =
        serde_json::from_str(&body).map_err(|_| object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: "invalid OneLake workload identity token response JSON".into(),
        })?;
    let ttl = extract_oauth_ttl(&parsed, SystemTime::now());
    Ok(AcquiredToken {
        token: parsed.access_token,
        ttl,
        refreshable: true,
    })
}

#[derive(Deserialize)]
struct FabricTokenResponse {
    #[serde(alias = "access_token", alias = "accessToken", alias = "token")]
    token: String,
    #[serde(default, alias = "expires_on", alias = "expiresOn")]
    expires_on: Option<serde_json::Value>,
    #[serde(default, alias = "expires_in", alias = "expiresIn")]
    expires_in: Option<serde_json::Value>,
}

async fn acquire_fabric_workload_token(
    client: &reqwest::Client,
    service_url: &str,
    workload_host: &str,
    session_token: &str,
    cluster_identifier: &str,
) -> object_store::Result<AcquiredToken> {
    let mut url = Url::parse(service_url).map_err(|e| object_store::Error::Generic {
        store: "MicrosoftAzure",
        source: format!("invalid AZURE_FABRIC_TOKEN_SERVICE_URL: {e}").into(),
    })?;
    url.query_pairs_mut()
        .append_pair("resource", ONELAKE_STORAGE_RESOURCE);

    // Match object_store's FabricTokenOAuthProvider wire protocol (`x-ms-*` headers and
    // plain-text JWT body, while also tolerating JSON token envelopes).
    let body = send_token_request_with_retry(
        || {
            client
                .get(url.clone())
                .header("x-ms-partner-token", session_token)
                .header("x-ms-cluster-identifier", cluster_identifier)
                .header("x-ms-workload-resource-moniker", cluster_identifier)
                .header("x-ms-proxy-host", workload_host)
        },
        TOKEN_HTTP_MAX_ATTEMPTS,
        "OneLake Fabric workload token request",
    )
    .await?;
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return Err(object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: "OneLake Fabric workload token response body is empty".into(),
        });
    }
    let now = SystemTime::now();
    if trimmed.starts_with('{') {
        let parsed: FabricTokenResponse =
            serde_json::from_str(trimmed).map_err(|_| object_store::Error::Generic {
                store: "MicrosoftAzure",
                source: "invalid OneLake Fabric workload token response JSON".into(),
            })?;
        let ttl = parsed
            .expires_on
            .as_ref()
            .and_then(parse_json_u64)
            .and_then(|s| ttl_from_unix_secs(s, now))
            .or_else(|| {
                parsed
                    .expires_in
                    .as_ref()
                    .and_then(parse_json_u64)
                    .map(Duration::from_secs)
            })
            .or_else(|| jwt_remaining_ttl(&parsed.token, now));
        return Ok(AcquiredToken {
            token: parsed.token,
            ttl,
            refreshable: true,
        });
    }
    let token = trimmed.to_string();
    let ttl = jwt_remaining_ttl(&token, now);
    Ok(AcquiredToken {
        token,
        ttl,
        refreshable: true,
    })
}

async fn acquire_managed_identity_token(
    cfg: &ManagedIdentityConfig,
) -> object_store::Result<AcquiredToken> {
    let mut url = Url::parse(&cfg.endpoint).map_err(|e| object_store::Error::Generic {
        store: "MicrosoftAzure",
        source: format!("invalid Azure Managed Identity endpoint: {e}").into(),
    })?;
    let api_version = match cfg.auth {
        ManagedIdentityAuth::Imds => "2018-02-01",
        ManagedIdentityAuth::IdentityHeader { .. } => "2019-08-01",
        ManagedIdentityAuth::MsiSecret { .. } => "2017-09-01",
    };
    {
        let mut pairs = url.query_pairs_mut();
        pairs.append_pair("api-version", api_version);
        pairs.append_pair("resource", ONELAKE_STORAGE_RESOURCE);
        if let Some(client_id) = &cfg.client_id {
            pairs.append_pair("client_id", client_id);
        } else if let Some(object_id) = &cfg.object_id {
            pairs.append_pair("object_id", object_id);
        } else if let Some(msi_res_id) = &cfg.msi_resource_id {
            let param_name = match cfg.auth {
                ManagedIdentityAuth::IdentityHeader { .. } => "mi_res_id",
                ManagedIdentityAuth::Imds | ManagedIdentityAuth::MsiSecret { .. } => "msi_res_id",
            };
            pairs.append_pair(param_name, msi_res_id);
        }
    }

    let max_attempts = if cfg.retry_on_error {
        TOKEN_HTTP_MAX_ATTEMPTS
    } else {
        1
    };
    let body = send_token_request_with_retry(
        || {
            let req = cfg.client.get(url.clone());
            match &cfg.auth {
                ManagedIdentityAuth::Imds => {
                    req.header("Metadata", HeaderValue::from_static("true"))
                }
                ManagedIdentityAuth::IdentityHeader { header } => {
                    req.header("X-IDENTITY-HEADER", header)
                }
                ManagedIdentityAuth::MsiSecret { secret } => req.header("Secret", secret),
            }
        },
        max_attempts,
        "Azure Managed Identity token request",
    )
    .await?;
    let parsed: OAuthTokenResponse =
        serde_json::from_str(&body).map_err(|_| object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: "invalid Azure Managed Identity token JSON".into(),
        })?;
    let ttl = extract_oauth_ttl(&parsed, SystemTime::now());
    Ok(AcquiredToken {
        token: parsed.access_token,
        ttl,
        refreshable: true,
    })
}

#[derive(Deserialize)]
struct AzureCliTokenResponse {
    #[serde(rename = "accessToken")]
    access_token: String,
    #[serde(default)]
    expires_on: Option<serde_json::Value>,
    #[serde(default, rename = "expiresOn")]
    expires_on_str: Option<String>,
}

fn parse_azure_cli_expiry(resp: &AzureCliTokenResponse, now: SystemTime) -> Option<Duration> {
    if let Some(ttl) = resp
        .expires_on
        .as_ref()
        .and_then(parse_json_u64)
        .and_then(|secs| ttl_from_unix_secs(secs, now))
    {
        return Some(ttl);
    }
    // Prefer the JWT `exp` claim (always exact UTC Unix epoch) over naive `expiresOn` strings.
    if let Some(ttl) = jwt_remaining_ttl(&resp.access_token, now) {
        return Some(ttl);
    }
    if let Some(raw) = resp.expires_on_str.as_deref() {
        let trimmed = raw.trim();
        if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
            let secs = dt.timestamp().max(0) as u64;
            if let Some(ttl) = ttl_from_unix_secs(secs, now) {
                return Some(ttl);
            }
        }
        for fmt in [
            "%Y-%m-%d %H:%M:%S%.f",
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%dT%H:%M:%S%.f",
            "%Y-%m-%dT%H:%M:%S",
        ] {
            if let Ok(naive) = NaiveDateTime::parse_from_str(trimmed, fmt) {
                // Azure CLI emits naive `expiresOn` timestamps in the host's local timezone.
                if let Some(dt) = Local.from_local_datetime(&naive).earliest() {
                    let secs = dt.timestamp().max(0) as u64;
                    if let Some(ttl) = ttl_from_unix_secs(secs, now) {
                        return Some(ttl);
                    }
                }
            }
        }
    }
    None
}

async fn acquire_azure_cli_token(cfg: &AzureCliConfig) -> object_store::Result<AcquiredToken> {
    let mut cmd = if cfg!(windows) {
        let mut c = Command::new("cmd");
        c.args(["/C", "az"]);
        c
    } else {
        Command::new("az")
    };
    cmd.args([
        "account",
        "get-access-token",
        "--resource",
        ONELAKE_STORAGE_RESOURCE,
        "--output",
        "json",
    ]);
    if let Some(tenant_id) = &cfg.tenant_id {
        cmd.args(["--tenant", tenant_id]);
    }
    cmd.kill_on_drop(true);

    let output = tokio::time::timeout(cfg.timeout, cmd.output())
        .await
        .map_err(|_| token_request_error("Azure CLI token request timed out".into(), true))?
        .map_err(|e| object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: format!("failed to execute Azure CLI (`az`): {}", e.kind()).into(),
        })?;

    parse_azure_cli_output(output)
}

fn parse_azure_cli_output(output: std::process::Output) -> object_store::Result<AcquiredToken> {
    if !output.status.success() {
        return Err(token_request_error(
            format!("Azure CLI token request failed ({})", output.status),
            true,
        ));
    }

    let parsed: AzureCliTokenResponse =
        serde_json::from_slice(&output.stdout).map_err(|_| object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: "invalid Azure CLI token JSON".into(),
        })?;
    let ttl = parse_azure_cli_expiry(&parsed, SystemTime::now());
    Ok(AcquiredToken {
        token: parsed.access_token,
        ttl,
        refreshable: true,
    })
}

fn onelake_transport_builder(
    vars: impl IntoIterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
) -> MicrosoftAzureBuilder {
    let mut builder = MicrosoftAzureBuilder::new();
    let mut client_options = ClientOptions::new();
    let env: Vec<_> = utf8_env(vars).collect();
    // Apply unprefixed client options first so `AZURE_`-prefixed options deterministically win.
    for (key, value) in &env {
        let lower = key.to_ascii_lowercase();
        if !lower.starts_with("azure_")
            && let Ok(client_key) = lower.parse::<ClientConfigKey>()
        {
            client_options = client_options.with_config(client_key, value.clone());
        }
    }
    for (key, value) in &env {
        let lower = key.to_ascii_lowercase();
        if let Some(stripped) = lower.strip_prefix("azure_") {
            if let Ok(client_key) = stripped.parse::<ClientConfigKey>() {
                client_options = client_options.with_config(client_key, value.clone());
                continue;
            }
            // Storage endpoints belong to the validated OneLake URL, even
            // when a different Azure account uses an emulator.
            if let Ok(AzureConfigKey::DisableTagging) = lower.parse::<AzureConfigKey>() {
                builder = builder.with_config(AzureConfigKey::DisableTagging, value.clone());
            }
        }
    }
    builder
        .with_client_options(client_options)
        .with_retry(RetryConfig::default())
}

#[derive(Debug)]
struct OneLakeConnector(Arc<OneLakeCredentialProvider>);

impl HttpConnector for OneLakeConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(OneLakeStorageClient {
            inner: ReqwestConnector::default().connect(options)?,
            credentials: Arc::clone(&self.0),
        }))
    }
}

#[derive(Debug)]
struct OneLakeStorageClient {
    inner: HttpClient,
    credentials: Arc<OneLakeCredentialProvider>,
}

#[async_trait]
impl HttpService for OneLakeStorageClient {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let authorization = request.headers().get(AUTHORIZATION).cloned();
        // Replay only the rejected read, even for paginated listings. Writes still
        // invalidate the token so the next operation can use a rotated credential.
        let retry = request.method().is_safe().then(|| request.clone());
        let response = self.inner.execute(request).await?;
        if response.status() != reqwest::StatusCode::UNAUTHORIZED {
            return Ok(response);
        }
        let Some(rejected) = authorization
            .as_ref()
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
        else {
            return Ok(response);
        };
        self.credentials.invalidate_if_matching(rejected);
        let Some(mut retry) = retry else {
            return Ok(response);
        };
        if matches!(self.credentials.source, OneLakeTokenSource::StaticBearer(_)) {
            return Ok(response);
        }

        let token = self
            .credentials
            .get_bearer_token()
            .await
            .map_err(|e| HttpError::new(HttpErrorKind::Unknown, e))?;
        let mut authorization = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|e| HttpError::new(HttpErrorKind::Unknown, e))?;
        authorization.set_sensitive(true);
        retry.headers_mut().insert(AUTHORIZATION, authorization);
        let response = self.inner.execute(retry).await?;
        if response.status() == reqwest::StatusCode::UNAUTHORIZED {
            self.credentials.invalidate_if_matching(&token);
        }
        Ok(response)
    }
}

fn build_onelake_store(
    builder: MicrosoftAzureBuilder,
    credentials: Arc<OneLakeCredentialProvider>,
) -> object_store::Result<MicrosoftAzure> {
    builder
        .with_http_connector(OneLakeConnector(Arc::clone(&credentials)))
        .with_credentials(credentials)
        .with_skip_signature(false)
        .build()
}

/// Builds a [`MicrosoftAzure`] object store for `url`.
///
/// OneLake URLs (`*.fabric.microsoft.com`) use [`OneLakeCredentialProvider`] for dynamic
/// Entra bearer-token refresh and percent-decoded workspace container configuration.
/// Non-OneLake Azure Storage URLs keep `MicrosoftAzureBuilder::from_env()` unchanged.
pub(crate) fn get_azure_object_store(url: &Url) -> object_store::Result<MicrosoftAzure> {
    if is_onelake_url(url) {
        let credentials = Arc::new(OneLakeCredentialProvider::from_env()?);
        let builder = onelake_transport_builder(std::env::vars_os());
        let builder = apply_onelake_url(builder, url)?;
        return build_onelake_store(builder, credentials);
    }

    MicrosoftAzureBuilder::from_env()
        .with_url(url.to_string())
        .build()
}

#[expect(clippy::unwrap_used)]
#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::Router;
    use axum::routing::{get, post};
    use tokio::net::TcpListener;

    use super::*;

    fn make_jwt_with_exp(exp_secs: u64) -> String {
        let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"RS256","typ":"JWT"}"#);
        let payload = URL_SAFE_NO_PAD.encode(format!(r#"{{"exp":{exp_secs},"sub":"test"}}"#));
        format!("{header}.{payload}.sig")
    }

    fn make_refresh_due(provider: &OneLakeCredentialProvider) {
        let mut guard = provider.cache.lock().unwrap();
        let cached = guard.as_mut().unwrap();
        cached.lifetime.as_mut().unwrap().refresh_at = Instant::now();
    }

    #[test]
    fn ambient_onelake_endpoints_come_from_the_storage_url() {
        for (location, expected) in [
            ("abfss://ws@onelake.dfs.fabric.microsoft.com", None),
            ("https://westus-onelake.blob.fabric.microsoft.com/ws", None),
            (
                "https://ws.z28.onelake.fabric.microsoft.com/ws",
                Some("https://ws.z28.onelake.fabric.microsoft.com"),
            ),
        ] {
            let builder = onelake_transport_builder([
                (
                    "AZURE_STORAGE_ENDPOINT".into(),
                    "http://localhost:10000".into(),
                ),
                ("AZURE_ENDPOINT".into(), "https://other.invalid".into()),
                ("AZURE_DISABLE_TAGGING".into(), "true".into()),
            ]);
            let builder = apply_onelake_url(builder, &Url::parse(location).unwrap()).unwrap();
            assert_eq!(
                builder
                    .get_config_value(&AzureConfigKey::Endpoint)
                    .as_deref(),
                expected
            );
            assert_eq!(
                builder
                    .get_config_value(&AzureConfigKey::DisableTagging)
                    .as_deref(),
                Some("true")
            );
        }
    }

    #[test]
    fn onelake_urls_reject_custom_ports() {
        for raw in [
            "https://onelake.dfs.fabric.microsoft.com:8443/workspace",
            "abfs://workspace@onelake.dfs.fabric.microsoft.com:8443/",
            "abfss://workspace@ws.z28.onelake.fabric.microsoft.com:8443/",
            "wasb://workspace@onelake.blob.fabric.microsoft.com:8443/",
            "wasbs://workspace@onelake.blob.fabric.microsoft.com:8443/",
        ] {
            let url = Url::parse(raw).unwrap();
            assert!(is_onelake_url(&url));
            assert!(matches!(
                parse_onelake_url(&url),
                Err(object_store::Error::NotSupported { .. })
            ));
        }
        let url = Url::parse("https://onelake.dfs.fabric.microsoft.com:443/workspace").unwrap();
        assert_eq!(parse_onelake_url(&url).unwrap().container_name, "workspace");
    }

    #[test]
    fn test_is_onelake_url_and_percent_decoded_parsing() {
        let spaced = Url::parse(
            "abfss://Test%20Workspace@onelake.dfs.fabric.microsoft.com/lake.Lakehouse/Tables/dbo/t",
        )
        .unwrap();
        assert!(is_onelake_url(&spaced));
        let parsed = parse_onelake_url(&spaced).unwrap();
        assert_eq!(parsed.account_name, "onelake");
        assert_eq!(parsed.container_name, "Test Workspace");
        assert_eq!(parsed.endpoint, None);

        let https_url = Url::parse(
            "https://onelake.dfs.fabric.microsoft.com/My%20Workspace/lh.Lakehouse/Tables/dbo/t",
        )
        .unwrap();
        assert!(is_onelake_url(&https_url));
        let parsed = parse_onelake_url(&https_url).unwrap();
        assert_eq!(parsed.account_name, "onelake");
        assert_eq!(parsed.container_name, "My Workspace");
        assert_eq!(parsed.endpoint, None);

        let wspl_dfs =
            Url::parse("abfss://ws-1@ws1.z28.dfs.fabric.microsoft.com/lh/Tables/dbo/t").unwrap();
        assert!(is_onelake_url(&wspl_dfs));
        let parsed = parse_onelake_url(&wspl_dfs).unwrap();
        assert_eq!(parsed.account_name, "ws1.z28");
        assert_eq!(parsed.container_name, "ws-1");
        // WS-PL `.dfs.` leaves endpoint unset so `MicrosoftAzureBuilder` uses `.blob.fabric.microsoft.com`.
        assert_eq!(parsed.endpoint, None);

        let wspl_onelake =
            Url::parse("abfss://ws-1@ws1.z28.onelake.fabric.microsoft.com/lh/Tables/dbo/t")
                .unwrap();
        assert!(is_onelake_url(&wspl_onelake));
        let parsed = parse_onelake_url(&wspl_onelake).unwrap();
        assert_eq!(parsed.account_name, "ws1.z28");
        assert_eq!(parsed.container_name, "ws-1");
        assert_eq!(
            parsed.endpoint.as_deref(),
            Some("https://ws1.z28.onelake.fabric.microsoft.com")
        );

        let blob = Url::parse("abfss://c@acct.dfs.core.windows.net/path").unwrap();
        assert!(!is_onelake_url(&blob));
    }

    #[test]
    fn test_jwt_exp_parsing_and_margin_clamping() {
        let now = SystemTime::now();
        let now_secs = now.duration_since(UNIX_EPOCH).unwrap().as_secs();
        let jwt = make_jwt_with_exp(now_secs + 120);
        let ttl = jwt_remaining_ttl(&jwt, now).unwrap();
        assert!(ttl <= Duration::from_secs(120) && ttl >= Duration::from_secs(118));

        let expired = make_jwt_with_exp(now_secs.saturating_sub(60));
        assert_eq!(jwt_remaining_ttl(&expired, now), Some(Duration::ZERO));

        assert_eq!(jwt_remaining_ttl("not-a-jwt", now), None);

        // Ratio clamping ensures a short 20s token does not immediately look expired under a 300s margin.
        let instant = Instant::now();
        let lifetime = TokenLifetime::new(
            instant,
            Some(Duration::from_secs(20)),
            Duration::from_secs(300),
        );
        assert_eq!(
            lifetime.refresh_at.duration_since(instant),
            Duration::from_secs(10)
        );
    }

    #[tokio::test]
    async fn test_onelake_ignores_account_key_and_uses_access_token() {
        let mut env = HashMap::new();
        env.insert(
            "AZURE_STORAGE_ACCOUNT_KEY".to_string(),
            "dGVzdGtleQ==".to_string(),
        );
        env.insert(
            "AZURE_STORAGE_SAS_KEY".to_string(),
            "sv=2023-01-03&sig=abc".to_string(),
        );
        env.insert(
            "AZURE_ACCESS_TOKEN".to_string(),
            "entra-token-123".to_string(),
        );

        let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
        let debug_str = format!("{provider:?}");
        assert!(!debug_str.contains("entra-token-123"));

        let token = provider.get_bearer_token().await.unwrap();
        assert_eq!(token, "entra-token-123");
        let cache = provider.cache.lock().unwrap();
        assert!(cache.as_ref().unwrap().lifetime.is_none());
    }

    #[cfg(unix)]
    #[test]
    fn onelake_ignores_non_utf8_environment_entries() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let env = utf8_env([
            ("UNRELATED".into(), OsString::from_vec(vec![0xff])),
            ("AZURE_STORAGE_TOKEN".into(), "token".into()),
        ])
        .collect();
        let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
        assert!(matches!(
            provider.source,
            OneLakeTokenSource::StaticBearer(_)
        ));
    }

    #[test]
    fn onelake_auto_prefers_bearer_token_over_other_identities() {
        let mut env = HashMap::from([
            ("AZURE_STORAGE_TOKEN".to_string(), "token".to_string()),
            ("AZURE_USE_AZURE_CLI".to_string(), "true".to_string()),
        ]);
        for additions in [
            &[][..],
            &[
                ("AZURE_CLIENT_ID", "client"),
                ("AZURE_CLIENT_SECRET", "secret"),
                ("AZURE_TENANT_ID", "tenant"),
            ],
            &[("AZURE_FEDERATED_TOKEN_FILE", "assertion")],
        ] {
            env.extend(
                additions
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string())),
            );
            let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
            assert!(matches!(
                provider.source,
                OneLakeTokenSource::StaticBearer(_)
            ));
        }

        env.insert("AZURE_CREDENTIAL_TYPE".into(), "client_secret".into());
        let forced = OneLakeCredentialProvider::from_env_map(&env).unwrap();
        assert!(matches!(
            forced.source,
            OneLakeTokenSource::ClientSecret { .. }
        ));

        // Rotating token file takes precedence over static bearer, workload identity,
        // client secret, and Azure CLI in auto mode.
        env.remove("AZURE_CREDENTIAL_TYPE");
        env.insert("AZURE_STORAGE_TOKEN_FILE".into(), "/tmp/token".into());
        let with_token_file = OneLakeCredentialProvider::from_env_map(&env).unwrap();
        assert!(matches!(
            with_token_file.source,
            OneLakeTokenSource::TokenFile(ref path) if path == std::path::Path::new("/tmp/token")
        ));
    }

    #[tokio::test]
    async fn test_token_file_rotates_on_expiry_and_invalidation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let initial_jwt = make_jwt_with_exp(now_secs + 1800);
        std::fs::write(&path, &initial_jwt).unwrap();

        let mut env = HashMap::from([("AZURE_STORAGE_TOKEN".to_string(), "static".to_string())]);
        env.insert(
            "AZURE_STORAGE_TOKEN_FILE".to_string(),
            path.to_string_lossy().to_string(),
        );
        let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();

        let first = provider.get_bearer_token().await.unwrap();
        assert_eq!(first, initial_jwt);

        {
            let mut guard = provider.cache.lock().unwrap();
            let lifetime = guard.as_mut().unwrap().lifetime.as_mut().unwrap();
            lifetime.refresh_at = Instant::now();
            lifetime.expires_at = lifetime.refresh_at;
        }
        std::fs::write(&path, make_jwt_with_exp(0)).unwrap();
        assert!(provider.get_bearer_token().await.is_err());

        let next_jwt = make_jwt_with_exp(now_secs + 3600);
        std::fs::write(&path, &next_jwt).unwrap();
        let second = provider.get_bearer_token().await.unwrap();
        assert_eq!(second, next_jwt);

        let third_jwt = make_jwt_with_exp(now_secs + 7200);
        std::fs::write(&path, &third_jwt).unwrap();
        // Still cached before expiry
        assert_eq!(provider.get_bearer_token().await.unwrap(), next_jwt);
        // Explicit invalidation forces immediate refresh
        provider.invalidate();
        assert_eq!(provider.get_bearer_token().await.unwrap(), third_jwt);
    }

    #[tokio::test]
    async fn proactive_refresh_keeps_valid_token_during_file_rotation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        let env = HashMap::from([(
            "AZURE_STORAGE_TOKEN_FILE".into(),
            path.to_string_lossy().into_owned(),
        )]);
        let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
        for replacement in [None, Some("  \n".into()), Some(make_jwt_with_exp(0))] {
            std::fs::write(&path, "cached").unwrap();
            let initial = provider.get_credential().await.unwrap();
            match replacement {
                Some(contents) => std::fs::write(&path, contents).unwrap(),
                None => std::fs::remove_file(&path).unwrap(),
            }
            make_refresh_due(&provider);
            let fallback = provider.get_credential().await.unwrap();
            assert!(Arc::ptr_eq(&initial, &fallback));
            provider.invalidate();
            let err = provider.get_bearer_token().await.unwrap_err();
            assert!(is_transient_token_error(&err));
            assert!(provider.cache.lock().unwrap().is_none());
        }
        std::fs::write(&path, "rotated").unwrap();
        assert_eq!(provider.get_bearer_token().await.unwrap(), "rotated");
    }

    #[test]
    fn onelake_storage_authority_alias_selects_service_principal() {
        let env = HashMap::from([
            ("AZURE_STORAGE_CLIENT_ID".to_string(), "client".to_string()),
            (
                "AZURE_STORAGE_CLIENT_SECRET".to_string(),
                "secret".to_string(),
            ),
            (
                "AZURE_STORAGE_AUTHORITY_ID".to_string(),
                "tenant".to_string(),
            ),
        ]);
        let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
        assert!(
            matches!(provider.source, OneLakeTokenSource::ClientSecret { tenant_id, .. } if tenant_id == "tenant")
        );
    }

    #[test]
    fn onelake_identity_endpoint_alias_selects_explicit_imds() {
        let endpoint = "http://127.0.0.1:1234/token";
        for key in ["IDENTITY_ENDPOINT", "AZURE_IDENTITY_ENDPOINT"] {
            let env = HashMap::from([(key.to_string(), endpoint.to_string())]);
            let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
            assert!(
                matches!(provider.source, OneLakeTokenSource::ManagedIdentity(cfg)
                if cfg.endpoint == endpoint && matches!(cfg.auth, ManagedIdentityAuth::Imds)),
                "{key}"
            );
        }
    }

    #[test]
    fn onelake_cli_boolean_alias_selects_cli() {
        let env = HashMap::from([("AZURE_USE_AZURE_CLI".to_string(), "Y".to_string())]);
        let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
        assert!(matches!(provider.source, OneLakeTokenSource::AzureCli(_)));
    }

    #[test]
    fn onelake_cli_fallback_requires_an_unset_flag() {
        let mut env = HashMap::new();
        let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
        assert!(matches!(
            provider.source,
            OneLakeTokenSource::AutoManagedIdentityThenCli { .. }
        ));

        for key in ["AZURE_USE_AZURE_CLI", "AZURE_STORAGE_USE_AZURE_CLI"] {
            env.insert(key.into(), "false".into());
            let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
            assert!(matches!(
                provider.source,
                OneLakeTokenSource::ManagedIdentity(_)
            ));
            // The storage-specific flag takes precedence over the general flag.
            env.insert(key.into(), "true".into());
            let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
            assert!(matches!(provider.source, OneLakeTokenSource::AzureCli(_)));
        }
    }

    #[test]
    fn oauth_flows_validate_the_selected_authority_before_acquisition() {
        for (kind, setting) in [
            ("client_secret", "AZURE_CLIENT_SECRET"),
            ("workload_identity", "AZURE_FEDERATED_TOKEN_FILE"),
        ] {
            for key in ["AZURE_STORAGE_AUTHORITY_HOST", "AZURE_AUTHORITY_HOST"] {
                let mut env = HashMap::from([
                    ("AZURE_CLIENT_ID".into(), "client".into()),
                    ("AZURE_TENANT_ID".into(), "tenant".into()),
                    (setting.into(), "fixture".into()),
                    (key.into(), "http://example.org".into()),
                ]);
                assert!(OneLakeCredentialProvider::from_env_map(&env).is_err());
                env.insert("AZURE_CREDENTIAL_TYPE".into(), kind.into());
                assert!(OneLakeCredentialProvider::from_env_map(&env).is_err());
                env.insert(key.into(), "https://example.org/".into());
                assert!(OneLakeCredentialProvider::from_env_map(&env).is_ok());
            }
        }
        assert!(validate_token_endpoint("http://example.org/token", false).is_err());
        assert!(validate_token_endpoint("https://example.org/token", false).is_ok());
    }

    #[tokio::test]
    async fn token_requests_do_not_follow_redirects() {
        let hits = Arc::new(AtomicUsize::new(0));
        let redirected = Arc::clone(&hits);
        let app = Router::new()
            .route(
                "/tenant/oauth2/v2.0/token",
                post(|| async { axum::response::Redirect::temporary("/other") }),
            )
            .route(
                "/other",
                post(move || async move {
                    redirected.fetch_add(1, Ordering::SeqCst);
                    r#"{"access_token":"unexpected"}"#
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let env = HashMap::from([
            ("AZURE_CLIENT_ID".into(), "client".into()),
            ("AZURE_CLIENT_SECRET".into(), "secret".into()),
            ("AZURE_TENANT_ID".into(), "tenant".into()),
            ("AZURE_AUTHORITY_HOST".into(), format!("http://{addr}")),
        ]);
        let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
        let error = provider.get_bearer_token().await.unwrap_err();
        assert!(error.to_string().contains("HTTP 307"), "{error}");
        assert_eq!(hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn storage_401_refreshes_only_the_rejected_token_and_retries_only_reads() {
        use object_store::ObjectStoreExt;
        use object_store::path::Path;
        use reqwest::{Method, StatusCode};

        let requests = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&requests);
        let app = Router::new().fallback(move |method: Method, headers: axum::http::HeaderMap| {
            let auth = headers[AUTHORIZATION].to_str().unwrap();
            observed.lock().unwrap().push((method, auth.to_string()));
            let status = match auth {
                "Bearer rotated" => StatusCode::OK,
                "Bearer forbidden" => StatusCode::FORBIDDEN,
                _ => StatusCode::UNAUTHORIZED,
            };
            async move {
                (
                    status,
                    [
                        ("etag", "version"),
                        ("last-modified", "Mon, 01 Jan 2024 00:00:00 GMT"),
                    ],
                    "data",
                )
            }
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("token");
        std::fs::write(&file, "old").unwrap();
        let env = HashMap::from([(
            "AZURE_STORAGE_TOKEN_FILE".into(),
            file.to_string_lossy().into_owned(),
        )]);
        let credentials = Arc::new(OneLakeCredentialProvider::from_env_map(&env).unwrap());
        let builder = MicrosoftAzureBuilder::new()
            .with_account("onelake")
            .with_container_name("workspace")
            .with_endpoint(format!("http://{addr}"))
            .with_allow_http(true);
        let store = build_onelake_store(builder, Arc::clone(&credentials)).unwrap();
        let path = Path::from("file");
        assert_eq!(credentials.get_bearer_token().await.unwrap(), "old");
        std::fs::write(&file, "rotated").unwrap();
        let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(bytes.as_ref(), b"data");

        // The second rejection must also clear the cached token.
        credentials.invalidate();
        std::fs::write(&file, "rejected").unwrap();
        assert!(matches!(
            store.head(&path).await,
            Err(object_store::Error::Unauthenticated { .. })
        ));
        std::fs::write(&file, "write").unwrap();
        assert!(matches!(
            store.put(&path, "data".into()).await,
            Err(object_store::Error::Unauthenticated { .. })
        ));
        std::fs::write(&file, "forbidden").unwrap();
        assert!(matches!(
            store.get(&path).await,
            Err(object_store::Error::PermissionDenied { .. })
        ));
        std::fs::write(&file, "unused").unwrap();
        assert_eq!(credentials.get_bearer_token().await.unwrap(), "forbidden");
        assert_eq!(
            *requests.lock().unwrap(),
            [
                (Method::GET, "Bearer old".to_string()),
                (Method::GET, "Bearer rotated".to_string()),
                (Method::HEAD, "Bearer rejected".to_string()),
                (Method::HEAD, "Bearer rejected".to_string()),
                (Method::PUT, "Bearer write".to_string()),
                (Method::GET, "Bearer forbidden".to_string()),
            ]
        );
    }

    #[tokio::test]
    async fn test_imds_dynamic_refresh_and_single_flight() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = Arc::clone(&calls);

        let app = Router::new().route(
            "/metadata/identity/oauth2/token",
            get(move || {
                let calls = Arc::clone(&calls_clone);
                async move {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    let now_secs = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_secs();
                    let expires_on = now_secs + 3600;
                    format!(
                        r#"{{"access_token":"msi-tok-{n}","expires_on":"{expires_on}","expires_in":"1"}}"#
                    )
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let mut env = HashMap::new();
        env.insert(
            "AZURE_MSI_ENDPOINT".to_string(),
            format!("http://{addr}/metadata/identity/oauth2/token"),
        );
        let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();

        // Concurrent callers share a single flight
        let (t1, t2, t3) = tokio::join!(
            provider.get_bearer_token(),
            provider.get_bearer_token(),
            provider.get_bearer_token()
        );
        assert_eq!(t1.unwrap(), "msi-tok-1");
        assert_eq!(t2.unwrap(), "msi-tok-1");
        assert_eq!(t3.unwrap(), "msi-tok-1");
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        make_refresh_due(&provider);
        assert_eq!(provider.get_bearer_token().await.unwrap(), "msi-tok-2");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn proactive_refresh_shares_fallback_until_invalidation() {
        use axum::http::StatusCode;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let env = HashMap::from([("AZURE_IMDS_ENDPOINT".into(), format!("http://{addr}/token"))]);
        let mut provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
        // Count each refresh independently of HTTP retries.
        let OneLakeTokenSource::ManagedIdentity(cfg) = &mut provider.source else {
            unreachable!()
        };
        cfg.retry_on_error = false;
        let provider = Arc::new(provider);
        let calls = Arc::new(AtomicUsize::new(0));
        let requests = Arc::clone(&calls);
        let invalidator = Arc::clone(&provider);
        let app = Router::new().route(
            "/token",
            get(move || {
                let n = requests.fetch_add(1, Ordering::SeqCst);
                let invalidator = Arc::clone(&invalidator);
                async move {
                    match n {
                        0 => (
                            StatusCode::OK,
                            r#"{"access_token":"cached","expires_in":3600}"#,
                        ),
                        1 => (StatusCode::SERVICE_UNAVAILABLE, ""),
                        2 => (
                            StatusCode::OK,
                            r#"{"access_token":"expired","expires_in":0}"#,
                        ),
                        3 => (StatusCode::OK, r#"{"access_token":"","expires_in":3600}"#),
                        4 => (StatusCode::OK, r#"{"access_token":"  ","expires_in":3600}"#),
                        5 => (StatusCode::FORBIDDEN, ""),
                        _ => {
                            // Simulate a storage 401 during the token service request.
                            invalidator.invalidate_if_matching("cached");
                            (StatusCode::TOO_MANY_REQUESTS, "")
                        }
                    }
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let initial = provider.get_credential().await.unwrap();
        for expected_calls in [2, 3, 4, 5] {
            make_refresh_due(&provider);
            let (catalog, storage) =
                tokio::join!(provider.get_bearer_token(), provider.get_credential());
            assert_eq!(catalog.unwrap(), "cached");
            assert!(Arc::ptr_eq(&storage.unwrap(), &initial));
            assert_eq!(calls.load(Ordering::SeqCst), expected_calls);
        }

        make_refresh_due(&provider);
        // A permanent error must be surfaced even before hard expiry.
        assert!(provider.get_bearer_token().await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 6);
        assert!(provider.get_bearer_token().await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 7);
        assert!(provider.cache.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn token_errors_redact_service_output_and_urls() {
        let app = Router::new()
            .route(
                "/denied",
                get(|| async { (reqwest::StatusCode::FORBIDDEN, "private-sentinel") }),
            )
            .route("/malformed", get(|| async { r#""private-sentinel""# }));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        for (endpoint, diagnostic) in [
            (format!("http://{addr}/denied"), "HTTP 403"),
            (format!("http://{addr}/malformed"), "JSON"),
            (
                "invalid://private-sentinel/?sig=private-sentinel".into(),
                "failed",
            ),
        ] {
            let env = HashMap::from([
                ("AZURE_IMDS_ENDPOINT".into(), endpoint),
                ("AZURE_CLIENT_ID".into(), "private-sentinel".into()),
            ]);
            let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
            let err = provider.get_bearer_token().await.unwrap_err();
            assert!(err.to_string().contains(diagnostic), "{err}");
            assert!(!format!("{err} {err:?}").contains("private-sentinel"));
            assert!(!format!("{provider:?}").contains("private-sentinel"));
        }
    }

    #[cfg(unix)]
    #[test]
    fn cli_errors_redact_output_and_only_nonzero_exits_are_transient() {
        use std::os::unix::process::ExitStatusExt;
        for code in [0, 1] {
            let output = std::process::Output {
                status: std::process::ExitStatus::from_raw(code << 8),
                stdout: br#""private-sentinel""#.to_vec(),
                stderr: b"private-sentinel".to_vec(),
            };
            let err = parse_azure_cli_output(output).err().unwrap();
            assert_eq!(is_transient_token_error(&err), code != 0);
            assert!(err.to_string().contains("Azure CLI"));
            assert!(!format!("{err} {err:?}").contains("private-sentinel"));
        }
    }

    #[test]
    fn invalid_proxy_errors_redact_credentials() {
        let env = HashMap::from([(
            "AZURE_PROXY_URL".into(),
            "http://user:private-sentinel@invalid:bad-port".into(),
        )]);
        let err = OneLakeCredentialProvider::from_env_map(&env).unwrap_err();
        assert!(err.to_string().contains("proxy URL"));
        assert!(!format!("{err} {err:?}").contains("private-sentinel"));
    }

    #[test]
    fn invalid_onelake_urls_redact_query_strings() {
        let url =
            Url::parse("https://onelake.dfs.fabric.microsoft.com/?sig=private-sentinel").unwrap();
        let err = parse_onelake_url(&url).err().unwrap();
        assert!(!format!("{err} {err:?}").contains("private-sentinel"));

        let url = Url::parse("https://onelake.dfs.fabric.microsoft.com/ws").unwrap();
        let builder = MicrosoftAzureBuilder::new()
            .with_endpoint("https://invalid:bad-port/?sig=private-sentinel".to_string());
        let err = apply_onelake_url(builder, &url).err().unwrap();
        assert!(!format!("{err} {err:?}").contains("private-sentinel"));
    }

    #[tokio::test]
    async fn test_client_secret_oauth_flow_and_redacted_debug() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = Arc::clone(&calls);

        let app = Router::new().route(
            "/tenant-1/oauth2/v2.0/token",
            post(move || {
                let calls = Arc::clone(&calls_clone);
                async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    format!(r#"{{"access_token":"sp-tok-{n}","expires_in":3600}}"#)
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let mut env = HashMap::new();
        env.insert("AZURE_CLIENT_ID".to_string(), "cid-1".to_string());
        env.insert(
            "AZURE_CLIENT_SECRET".to_string(),
            "super-secret-value".to_string(),
        );
        env.insert("AZURE_TENANT_ID".to_string(), "tenant-1".to_string());
        env.insert("AZURE_AUTHORITY_HOST".to_string(), format!("http://{addr}"));

        let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
        let debug_str = format!("{provider:?}");
        assert!(!debug_str.contains("super-secret-value"));
        assert!(debug_str.contains("ClientSecret"));
        assert!(!debug_str.contains("cid-1"));
        assert!(!debug_str.contains("tenant-1"));
        assert!(!debug_str.contains(&addr.to_string()));

        assert_eq!(provider.get_bearer_token().await.unwrap(), "sp-tok-1");
        assert_eq!(provider.get_bearer_token().await.unwrap(), "sp-tok-1");
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        provider.invalidate();
        assert_eq!(provider.get_bearer_token().await.unwrap(), "sp-tok-2");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_fabric_workload_official_env_headers_and_plaintext_jwt() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = Arc::clone(&calls);

        let app = Router::new().route(
            "/fabric-token",
            get(move |headers: axum::http::HeaderMap| {
                let calls = Arc::clone(&calls_clone);
                async move {
                    assert_eq!(
                        headers
                            .get("x-ms-partner-token")
                            .and_then(|v| v.to_str().ok()),
                        Some("sess-secret")
                    );
                    assert_eq!(
                        headers
                            .get("x-ms-cluster-identifier")
                            .and_then(|v| v.to_str().ok()),
                        Some("cluster-42")
                    );
                    assert_eq!(
                        headers
                            .get("x-ms-workload-resource-moniker")
                            .and_then(|v| v.to_str().ok()),
                        Some("cluster-42")
                    );
                    assert_eq!(
                        headers.get("x-ms-proxy-host").and_then(|v| v.to_str().ok()),
                        Some("workload.fabric.local")
                    );
                    let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    let now_secs = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_secs();
                    make_jwt_with_exp(now_secs + 3600 + n as u64)
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let mut env = HashMap::new();
        env.insert(
            "AZURE_FABRIC_TOKEN_SERVICE_URL".to_string(),
            format!("http://{addr}/fabric-token"),
        );
        env.insert(
            "AZURE_FABRIC_WORKLOAD_HOST".to_string(),
            "workload.fabric.local".to_string(),
        );
        env.insert(
            "AZURE_FABRIC_SESSION_TOKEN".to_string(),
            "sess-secret".to_string(),
        );
        env.insert(
            "AZURE_FABRIC_CLUSTER_IDENTIFIER".to_string(),
            "cluster-42".to_string(),
        );

        let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
        let debug_str = format!("{provider:?}");
        assert!(debug_str.contains("FabricWorkload"));
        assert!(!debug_str.contains("sess-secret"));
        assert!(!debug_str.contains("cluster-42"));
        assert!(!debug_str.contains("workload.fabric.local"));

        let t1 = provider.get_bearer_token().await.unwrap();
        let t2 = provider.get_bearer_token().await.unwrap();
        assert_eq!(t1, t2);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        provider.invalidate();
        let t3 = provider.get_bearer_token().await.unwrap();
        assert_ne!(t1, t3);
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        // Auto selection can start with a supplied storage token and refresh via Fabric.
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let supplied = make_jwt_with_exp(now + 1800);
        env.insert("AZURE_STORAGE_TOKEN".to_string(), supplied.clone());
        let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
        assert_eq!(provider.get_bearer_token().await.unwrap(), supplied);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        provider.invalidate_if_matching(&supplied);
        assert_ne!(provider.get_bearer_token().await.unwrap(), supplied);
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        env.insert("AZURE_CREDENTIAL_TYPE".to_string(), "fabric".to_string());
        let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
        assert_ne!(provider.get_bearer_token().await.unwrap(), supplied);
        assert_eq!(calls.load(Ordering::SeqCst), 4);

        env.remove("AZURE_CREDENTIAL_TYPE");
        let expiring = make_jwt_with_exp(now + 60);
        env.insert("AZURE_STORAGE_TOKEN".to_string(), expiring.clone());
        let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
        assert_ne!(provider.get_bearer_token().await.unwrap(), expiring);
        assert_eq!(calls.load(Ordering::SeqCst), 5);
    }

    #[test]
    fn test_parse_azure_cli_expiry_prefers_jwt_and_parses_local_time() {
        let now = SystemTime::now();
        let now_secs = now.duration_since(UNIX_EPOCH).unwrap().as_secs();
        let jwt = make_jwt_with_exp(now_secs + 3600);

        // Even if naive `expiresOn` looks expired in UTC (e.g. negative local offset),
        // JWT `exp` takes precedence and yields ~1h TTL.
        let resp = AzureCliTokenResponse {
            access_token: jwt,
            expires_on: None,
            expires_on_str: Some("2000-01-01 00:00:00.000000".to_string()),
        };
        let ttl = parse_azure_cli_expiry(&resp, now).unwrap();
        assert!(ttl > Duration::from_secs(3500) && ttl <= Duration::from_secs(3600));

        // For non-JWT opaque tokens, naive `expiresOn` is parsed in local timezone.
        let future_local = Local::now() + chrono::Duration::seconds(1800);
        let opaque_resp = AzureCliTokenResponse {
            access_token: "opaque-token".to_string(),
            expires_on: None,
            expires_on_str: Some(future_local.format("%Y-%m-%d %H:%M:%S%.6f").to_string()),
        };
        let ttl = parse_azure_cli_expiry(&opaque_resp, now).unwrap();
        assert!(ttl > Duration::from_secs(1700) && ttl <= Duration::from_secs(1810));
    }

    #[test]
    fn refresh_lifetime_bounds_unknown_and_overflowing_expiry() {
        let now = Instant::now();
        let response: OAuthTokenResponse =
            serde_json::from_str(r#"{"access_token":"opaque","expires_in":18446744073709551615}"#)
                .unwrap();
        let overflow = extract_oauth_ttl(&response, SystemTime::now());
        assert_eq!(overflow, Some(Duration::from_secs(u64::MAX)));
        for ttl in [None, overflow] {
            let lifetime = TokenLifetime::new(now, ttl, DEFAULT_REFRESH_MARGIN);
            assert_eq!(
                lifetime.refresh_at - now,
                DEFAULT_OPAQUE_REFRESHABLE_TOKEN_TTL / 2
            );
            assert_eq!(
                lifetime.expires_at - now,
                DEFAULT_OPAQUE_REFRESHABLE_TOKEN_TTL
            );
        }
    }

    #[test]
    fn refresh_backoff_stops_at_expiry() {
        let now = Instant::now();
        let mut lifetime =
            TokenLifetime::new(now, Some(Duration::from_secs(3600)), DEFAULT_REFRESH_MARGIN);
        let refresh_at = now + Duration::from_secs(3300);
        let expires_at = now + Duration::from_secs(3600);
        assert_eq!(lifetime.refresh_at, refresh_at);
        assert!(lifetime.defer_refresh(refresh_at));
        assert_eq!(
            lifetime.refresh_at,
            refresh_at + TOKEN_REFRESH_FAILURE_BACKOFF
        );
        assert!(lifetime.defer_refresh(expires_at - Duration::from_secs(1)));
        assert_eq!(lifetime.refresh_at, expires_at);
        assert!(!lifetime.defer_refresh(expires_at));
    }

    #[test]
    fn test_is_onelake_url_rejects_non_storage_fabric_hosts() {
        for non_storage in [
            "https://fabric.microsoft.com/docs/page",
            "https://api.fabric.microsoft.com/v1/workspaces",
            "https://onelake.table.fabric.microsoft.com/iceberg/v1/config",
            "https://foo.bar.fabric.microsoft.com/ws/lh",
        ] {
            let url = Url::parse(non_storage).unwrap();
            assert!(
                !is_onelake_url(&url),
                "expected non-storage Fabric URL to be rejected: {non_storage}"
            );
        }
        for storage in [
            "https://onelake.dfs.fabric.microsoft.com/ws/lh",
            "https://westus-onelake.blob.fabric.microsoft.com/ws/lh",
            "https://ws1.z28.onelake.fabric.microsoft.com/ws/lh",
            "abfss://ws@ws1.z28.dfs.fabric.microsoft.com/lh",
        ] {
            let url = Url::parse(storage).unwrap();
            assert!(
                is_onelake_url(&url),
                "expected OneLake storage URL to be accepted: {storage}"
            );
        }
    }

    #[tokio::test]
    async fn test_imds_bypasses_azure_proxy_url() {
        let imds_hits = Arc::new(AtomicUsize::new(0));
        let imds_hits_clone = Arc::clone(&imds_hits);
        let imds_app = Router::new().route(
            "/metadata/identity/oauth2/token",
            get(move || {
                let hits = Arc::clone(&imds_hits_clone);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    r#"{"access_token":"direct-imds-tok","expires_in":3600}"#
                }
            }),
        );
        let imds_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let imds_addr = imds_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(imds_listener, imds_app).await;
        });

        let proxy_hits = Arc::new(AtomicUsize::new(0));
        let proxy_hits_clone = Arc::clone(&proxy_hits);
        let proxy_app = Router::new().fallback(move || {
            let hits = Arc::clone(&proxy_hits_clone);
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                (axum::http::StatusCode::FORBIDDEN, "blocked by proxy")
            }
        });
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(proxy_listener, proxy_app).await;
        });

        let mut env = HashMap::new();
        env.insert(
            "AZURE_MSI_ENDPOINT".to_string(),
            format!("http://{imds_addr}/metadata/identity/oauth2/token"),
        );
        env.insert(
            "AZURE_PROXY_URL".to_string(),
            format!("http://{proxy_addr}"),
        );
        let provider = OneLakeCredentialProvider::from_env_map(&env).unwrap();
        let token = provider.get_bearer_token().await.unwrap();
        assert_eq!(token, "direct-imds-tok");
        assert_eq!(imds_hits.load(Ordering::SeqCst), 1);
        assert_eq!(proxy_hits.load(Ordering::SeqCst), 0);
    }
}
