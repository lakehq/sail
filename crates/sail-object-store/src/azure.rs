// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use chrono::{DateTime, NaiveDateTime, Utc};
use log::debug;
use object_store::azure::{
    AzureConfigKey, AzureCredential, AzureCredentialProvider, MicrosoftAzure, MicrosoftAzureBuilder,
};
use object_store::{ClientConfigKey, ClientOptions, CredentialProvider, RetryConfig};
use percent_encoding::percent_decode_str;
use reqwest::header::HeaderValue;
use serde::Deserialize;
use tokio::process::Command;
use url::Url;

const ONELAKE_STORAGE_RESOURCE: &str = "https://storage.azure.com";
const ONELAKE_STORAGE_SCOPE: &str = "https://storage.azure.com/.default";
const DEFAULT_AUTHORITY_HOST: &str = "https://login.microsoftonline.com";
const DEFAULT_IMDS_ENDPOINT: &str = "http://169.254.169.254/metadata/identity/oauth2/token";
const DEFAULT_REFRESH_MARGIN: Duration = Duration::from_secs(300);
const DEFAULT_OPAQUE_FILE_TOKEN_TTL: Duration = Duration::from_secs(60);
const AUTO_IMDS_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const AUTO_IMDS_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const EXPLICIT_TOKEN_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_AZURE_CLI_TIMEOUT: Duration = Duration::from_secs(30);

/// Returns whether `url` targets a Microsoft Fabric OneLake endpoint
/// (e.g. `onelake.dfs.fabric.microsoft.com`, `onelake.blob.fabric.microsoft.com`,
/// regional `*.dfs.fabric.microsoft.com`, or workspace-level Private Link
/// `{workspace}.z??.(onelake|dfs|blob).fabric.microsoft.com`).
pub fn is_onelake_url(url: &Url) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    let lower = host.to_ascii_lowercase();
    lower == "fabric.microsoft.com" || lower.ends_with(".fabric.microsoft.com")
}

#[derive(Debug, Clone, Eq, PartialEq)]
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
    let host = url.host_str().ok_or_else(|| object_store::Error::Generic {
        store: "MicrosoftAzure",
        source: format!("OneLake URL missing host: {url}").into(),
    })?;
    let host_lower = host.to_ascii_lowercase();

    let (account_name, endpoint) = match host_lower.split_once('.') {
        // Workspace-level Private Link: `{workspaceid}.z??.(onelake|dfs|blob).fabric.microsoft.com`
        Some((workspace_id, rest))
            if rest.starts_with('z') && rest.ends_with("fabric.microsoft.com") =>
        {
            let (zone, _) = rest.split_once('.').unwrap_or((rest, ""));
            (
                format!("{workspace_id}.{zone}"),
                Some(format!("https://{host}")),
            )
        }
        Some((account, "dfs.fabric.microsoft.com"))
        | Some((account, "blob.fabric.microsoft.com")) => (account.to_string(), None),
        Some((account, rest)) if rest.ends_with(".fabric.microsoft.com") => {
            (account.to_string(), Some(format!("https://{host}")))
        }
        _ => {
            return Err(object_store::Error::Generic {
                store: "MicrosoftAzure",
                source: format!("unrecognized OneLake host in URL: {url}").into(),
            });
        }
    };

    let raw_container = match url.scheme() {
        "abfs" | "abfss" | "az" | "wasb" | "wasbs" => {
            if url.username().is_empty() {
                return Err(object_store::Error::Generic {
                    store: "MicrosoftAzure",
                    source: format!("OneLake URL missing workspace/container: {url}").into(),
                });
            }
            url.username()
        }
        "https" | "http" => url
            .path_segments()
            .and_then(|mut segments| segments.find(|s| !s.is_empty()))
            .ok_or_else(|| object_store::Error::Generic {
                store: "MicrosoftAzure",
                source: format!(
                    "OneLake HTTPS URL missing workspace/container path segment: {url}"
                )
                .into(),
            })?,
        other => {
            return Err(object_store::Error::Generic {
                store: "MicrosoftAzure",
                source: format!("unsupported OneLake URL scheme '{other}': {url}").into(),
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
    has_explicit_endpoint: bool,
) -> object_store::Result<MicrosoftAzureBuilder> {
    let parsed = parse_onelake_url(url)?;
    builder = builder
        .with_account(parsed.account_name)
        .with_container_name(parsed.container_name)
        .with_use_fabric_endpoint(true);
    if !has_explicit_endpoint && let Some(endpoint) = parsed.endpoint {
        builder = builder.with_endpoint(endpoint);
    }
    Ok(builder)
}

#[derive(Clone)]
struct CachedToken {
    token: String,
    credential: Arc<AzureCredential>,
    /// When to proactively refresh the token (`None` means never expires, e.g. static token).
    refresh_at: Option<Instant>,
}

impl CachedToken {
    fn is_fresh(&self, now: Instant) -> bool {
        self.refresh_at.is_none_or(|refresh_at| now < refresh_at)
    }
}

#[derive(Debug, Clone)]
struct AcquiredToken {
    token: String,
    /// Remaining lifetime from acquisition time, if known.
    ttl: Option<Duration>,
    /// Whether this token can be refreshed when expired or invalidated.
    refreshable: bool,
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
    connect_timeout: Duration,
    request_timeout: Duration,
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
        host: String,
        session_token: String,
        cluster_id: String,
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
        match self {
            Self::StaticBearer(_) => f.write_str("StaticBearer([REDACTED])"),
            Self::TokenFile(path) => f.debug_tuple("TokenFile").field(path).finish(),
            Self::ClientSecret {
                client_id,
                tenant_id,
                authority_host,
                ..
            } => f
                .debug_struct("ClientSecret")
                .field("client_id", client_id)
                .field("client_secret", &"[REDACTED]")
                .field("tenant_id", tenant_id)
                .field("authority_host", authority_host)
                .finish(),
            Self::WorkloadIdentity {
                client_id,
                tenant_id,
                federated_token_file,
                authority_host,
            } => f
                .debug_struct("WorkloadIdentity")
                .field("client_id", client_id)
                .field("tenant_id", tenant_id)
                .field("federated_token_file", federated_token_file)
                .field("authority_host", authority_host)
                .finish(),
            Self::FabricWorkload {
                service_url,
                host,
                cluster_id,
                ..
            } => f
                .debug_struct("FabricWorkload")
                .field("service_url", service_url)
                .field("host", host)
                .field("session_token", &"[REDACTED]")
                .field("cluster_id", cluster_id)
                .finish(),
            Self::ManagedIdentity(cfg) => f
                .debug_struct("ManagedIdentity")
                .field("endpoint", &cfg.endpoint)
                .field("client_id", &cfg.client_id)
                .finish(),
            Self::AzureCli(cfg) => f
                .debug_struct("AzureCli")
                .field("tenant_id", &cfg.tenant_id)
                .finish(),
            Self::AutoManagedIdentityThenCli { msi, cli, .. } => f
                .debug_struct("AutoManagedIdentityThenCli")
                .field("msi_endpoint", &msi.endpoint)
                .field("cli_tenant_id", &cli.tenant_id)
                .finish(),
        }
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
        "1" | "true" | "yes" | "on"
    )
}

fn build_http_client(
    timeout: Duration,
    connect_timeout: Option<Duration>,
) -> object_store::Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder().timeout(timeout);
    if let Some(ct) = connect_timeout {
        builder = builder.connect_timeout(ct);
    }
    builder.build().map_err(|e| object_store::Error::Generic {
        store: "MicrosoftAzure",
        source: format!("failed to build OneLake token HTTP client: {e}").into(),
    })
}

fn msi_config_from_env(
    env: &HashMap<String, String>,
    fast_auto_timeout: bool,
) -> (ManagedIdentityConfig, bool) {
    let client_id = env_var(env, &["AZURE_STORAGE_CLIENT_ID", "AZURE_CLIENT_ID"]);
    let object_id = env_var(env, &["AZURE_OBJECT_ID"]);
    let msi_resource_id = env_var(env, &["AZURE_MSI_RESOURCE_ID"]);

    if let (Some(endpoint), Some(header)) = (
        env_var(env, &["IDENTITY_ENDPOINT", "AZURE_IDENTITY_ENDPOINT"]),
        env_var(env, &["IDENTITY_HEADER", "AZURE_IDENTITY_HEADER"]),
    ) {
        return (
            ManagedIdentityConfig {
                endpoint,
                auth: ManagedIdentityAuth::IdentityHeader { header },
                client_id,
                object_id,
                msi_resource_id,
                connect_timeout: EXPLICIT_TOKEN_REQUEST_TIMEOUT,
                request_timeout: EXPLICIT_TOKEN_REQUEST_TIMEOUT,
            },
            true,
        );
    }

    if let (Some(endpoint), Some(secret)) = (
        env_var(env, &["MSI_ENDPOINT"]),
        env_var(env, &["MSI_SECRET"]),
    ) {
        return (
            ManagedIdentityConfig {
                endpoint,
                auth: ManagedIdentityAuth::MsiSecret { secret },
                client_id,
                object_id,
                msi_resource_id,
                connect_timeout: EXPLICIT_TOKEN_REQUEST_TIMEOUT,
                request_timeout: EXPLICIT_TOKEN_REQUEST_TIMEOUT,
            },
            true,
        );
    }

    let explicit_imds = env_var(env, &["AZURE_MSI_ENDPOINT", "AZURE_IMDS_ENDPOINT"]);
    let is_explicit = explicit_imds.is_some();
    let endpoint = explicit_imds.unwrap_or_else(|| DEFAULT_IMDS_ENDPOINT.to_string());
    let (connect_timeout, request_timeout) = if fast_auto_timeout && !is_explicit {
        (AUTO_IMDS_CONNECT_TIMEOUT, AUTO_IMDS_REQUEST_TIMEOUT)
    } else {
        (
            EXPLICIT_TOKEN_REQUEST_TIMEOUT,
            EXPLICIT_TOKEN_REQUEST_TIMEOUT,
        )
    };
    (
        ManagedIdentityConfig {
            endpoint,
            auth: ManagedIdentityAuth::Imds,
            client_id,
            object_id,
            msi_resource_id,
            connect_timeout,
            request_timeout,
        },
        is_explicit,
    )
}

impl OneLakeCredentialProvider {
    /// Builds a dynamic OneLake credential provider from the current process environment.
    ///
    /// OneLake requires Microsoft Entra bearer tokens; storage account keys
    /// (`AZURE_STORAGE_ACCOUNT_KEY`) and static account SAS keys (`AZURE_STORAGE_SAS_KEY`)
    /// are intentionally ignored so unrelated Azure Storage environment variables do not
    /// break OneLake authentication.
    pub fn from_env() -> object_store::Result<Self> {
        let env: HashMap<String, String> = std::env::vars().collect();
        Self::from_env_map(&env)
    }

    /// Creates a credential provider from a static bearer token (useful for explicit catalog
    /// bearer token configuration and tests).
    pub fn from_static_token(token: String) -> object_store::Result<Self> {
        let http_client = build_http_client(EXPLICIT_TOKEN_REQUEST_TIMEOUT, None)?;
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
            .is_some_and(|v| parse_env_bool(&v));

        let fabric_source = || {
            let service_url = env_var(env, &["AZURE_FABRIC_TOKEN_SERVICE_URL"])?;
            let host = env_var(env, &["AZURE_FABRIC_HOST"])?;
            let session_token = env_var(env, &["AZURE_FABRIC_SESSION_TOKEN"])?;
            let cluster_id = env_var(env, &["AZURE_FABRIC_CLUSTER_ID"])?;
            Some(OneLakeTokenSource::FabricWorkload {
                service_url,
                host,
                session_token,
                cluster_id,
            })
        };

        let credential_type = env_var(
            env,
            &["AZURE_STORAGE_CREDENTIAL_TYPE", "AZURE_CREDENTIAL_TYPE"],
        )
        .map(|s| s.to_ascii_lowercase());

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
                    source: "AZURE_CREDENTIAL_TYPE=fabric requires AZURE_FABRIC_TOKEN_SERVICE_URL, AZURE_FABRIC_HOST, AZURE_FABRIC_SESSION_TOKEN, and AZURE_FABRIC_CLUSTER_ID".into(),
                }
            })?,
            Some("azure_cli" | "cli") => OneLakeTokenSource::AzureCli(AzureCliConfig {
                tenant_id,
                timeout: DEFAULT_AZURE_CLI_TIMEOUT,
            }),
            Some("managed_identity" | "msi" | "imds") => {
                let (msi, _) = msi_config_from_env(env, false);
                OneLakeTokenSource::ManagedIdentity(msi)
            }
            Some("auto") | None => {
                if let Some(fabric) = fabric_source() {
                    fabric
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
                } else if let Some(path) = token_file {
                    OneLakeTokenSource::TokenFile(path)
                } else if use_azure_cli {
                    OneLakeTokenSource::AzureCli(AzureCliConfig {
                        tenant_id,
                        timeout: DEFAULT_AZURE_CLI_TIMEOUT,
                    })
                } else if let Some(token) = bearer_token {
                    OneLakeTokenSource::StaticBearer(token)
                } else {
                    let (msi, is_explicit) = msi_config_from_env(env, true);
                    if is_explicit {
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
            Some(other) => {
                return Err(object_store::Error::Generic {
                    store: "MicrosoftAzure",
                    source: format!(
                        "unsupported AZURE_CREDENTIAL_TYPE '{other}' for OneLake (OneLake requires Microsoft Entra bearer token authentication)"
                    )
                    .into(),
                });
            }
        };

        let http_client = build_http_client(EXPLICIT_TOKEN_REQUEST_TIMEOUT, None)?;
        Ok(Self {
            source,
            http_client,
            cache: Mutex::new(None),
            refresh_lock: tokio::sync::Mutex::new(()),
            refresh_margin: DEFAULT_REFRESH_MARGIN,
        })
    }

    #[cfg(test)]
    fn with_refresh_margin(mut self, margin: Duration) -> Self {
        self.refresh_margin = margin;
        self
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

        let acquired = self.acquire_token().await?;
        let now = Instant::now();
        let refresh_at =
            compute_refresh_instant(now, acquired.ttl, acquired.refreshable, self.refresh_margin);
        let entry = CachedToken {
            credential: Arc::new(AzureCredential::BearerToken(acquired.token.clone())),
            token: acquired.token,
            refresh_at,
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
                host,
                session_token,
                cluster_id,
            } => {
                acquire_fabric_workload_token(
                    &self.http_client,
                    service_url,
                    host,
                    session_token,
                    cluster_id,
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
                            debug!(
                                "OneLake Azure CLI token refresh failed ({cli_err}), retrying IMDS"
                            );
                            match acquire_managed_identity_token(msi).await {
                                Ok(token) => {
                                    if let Ok(mut g) = prefer_cli.lock() {
                                        *g = false;
                                    }
                                    return Ok(token);
                                }
                                Err(msi_err) => {
                                    return Err(object_store::Error::Generic {
                                        store: "MicrosoftAzure",
                                        source: format!(
                                            "failed to acquire OneLake Entra token via Azure CLI ({cli_err}) or Managed Identity ({msi_err})"
                                        )
                                        .into(),
                                    });
                                }
                            }
                        }
                    }
                }
                match acquire_managed_identity_token(msi).await {
                    Ok(token) => Ok(token),
                    Err(msi_err) => {
                        debug!(
                            "OneLake Managed Identity token fetch failed ({msi_err}), falling back to Azure CLI"
                        );
                        match acquire_azure_cli_token(cli).await {
                            Ok(token) => {
                                if let Ok(mut g) = prefer_cli.lock() {
                                    *g = true;
                                }
                                Ok(token)
                            }
                            Err(cli_err) => Err(object_store::Error::Generic {
                                store: "MicrosoftAzure",
                                source: format!(
                                    "failed to acquire OneLake Entra token via Managed Identity ({msi_err}) or Azure CLI ({cli_err})"
                                )
                                .into(),
                            }),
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

fn compute_refresh_instant(
    now: Instant,
    ttl: Option<Duration>,
    refreshable: bool,
    refresh_margin: Duration,
) -> Option<Instant> {
    if !refreshable {
        return None;
    }
    let ttl = ttl?;
    if ttl.is_zero() {
        return Some(now);
    }
    let clamped_margin = std::cmp::min(refresh_margin, ttl / 2);
    Some(now + ttl.saturating_sub(clamped_margin))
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
    let expiry = UNIX_EPOCH + Duration::from_secs(exp_secs);
    Some(expiry.duration_since(now).unwrap_or(Duration::ZERO))
}

fn ttl_from_unix_secs(expires_on_secs: u64, now: SystemTime) -> Duration {
    let expiry = UNIX_EPOCH + Duration::from_secs(expires_on_secs);
    expiry.duration_since(now).unwrap_or(Duration::ZERO)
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
    if let Some(secs) = resp.expires_on.as_ref().and_then(parse_json_u64) {
        return Some(ttl_from_unix_secs(secs, now));
    }
    if let Some(secs) = resp.expires_in.as_ref().and_then(parse_json_u64) {
        return Some(Duration::from_secs(secs));
    }
    jwt_remaining_ttl(&resp.access_token, now)
}

async fn acquire_token_from_file(path: &PathBuf) -> object_store::Result<AcquiredToken> {
    let raw = tokio::fs::read_to_string(path)
        .await
        .map_err(|e| object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: format!(
                "failed to read OneLake token file '{}': {e}",
                path.display()
            )
            .into(),
        })?;
    let token = raw.trim().to_string();
    if token.is_empty() {
        return Err(object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: format!("OneLake token file '{}' is empty", path.display()).into(),
        });
    }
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
    let resp =
        client
            .post(&url)
            .form(&form)
            .send()
            .await
            .map_err(|e| object_store::Error::Generic {
                store: "MicrosoftAzure",
                source: format!("OneLake OAuth2 client_secret token request failed: {e}").into(),
            })?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: format!(
                "OneLake OAuth2 client_secret token request returned HTTP {status}: {body}"
            )
            .into(),
        });
    }
    let parsed: OAuthTokenResponse =
        serde_json::from_str(&body).map_err(|e| object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: format!("invalid OneLake OAuth2 token response JSON: {e}").into(),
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
    federated_token_file: &PathBuf,
) -> object_store::Result<AcquiredToken> {
    let assertion = tokio::fs::read_to_string(federated_token_file)
        .await
        .map_err(|e| object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: format!(
                "failed to read Azure federated token file '{}': {e}",
                federated_token_file.display()
            )
            .into(),
        })?;
    let assertion = assertion.trim();
    let url = format!("{authority_host}/{tenant_id}/oauth2/v2.0/token");
    let form = [
        ("grant_type", "client_credentials"),
        ("client_id", client_id),
        (
            "client_assertion_type",
            "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
        ),
        ("client_assertion", assertion),
        ("scope", ONELAKE_STORAGE_SCOPE),
    ];
    let resp =
        client
            .post(&url)
            .form(&form)
            .send()
            .await
            .map_err(|e| object_store::Error::Generic {
                store: "MicrosoftAzure",
                source: format!("OneLake workload identity token request failed: {e}").into(),
            })?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: format!(
                "OneLake workload identity token request returned HTTP {status}: {body}"
            )
            .into(),
        });
    }
    let parsed: OAuthTokenResponse =
        serde_json::from_str(&body).map_err(|e| object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: format!("invalid OneLake workload identity token response JSON: {e}").into(),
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
    host: &str,
    session_token: &str,
    cluster_id: &str,
) -> object_store::Result<AcquiredToken> {
    let mut url = Url::parse(service_url).map_err(|e| object_store::Error::Generic {
        store: "MicrosoftAzure",
        source: format!("invalid AZURE_FABRIC_TOKEN_SERVICE_URL: {e}").into(),
    })?;
    url.query_pairs_mut()
        .append_pair("resource", ONELAKE_STORAGE_RESOURCE);

    let mut req = client.get(url);
    req = req.header("x-ms-fabric-host", host);
    req = req.header("x-ms-fabric-session-token", session_token);
    req = req.header("x-ms-fabric-cluster-id", cluster_id);
    let resp = req.send().await.map_err(|e| object_store::Error::Generic {
        store: "MicrosoftAzure",
        source: format!("OneLake Fabric workload token request failed: {e}").into(),
    })?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: format!("OneLake Fabric workload token request returned HTTP {status}: {body}")
                .into(),
        });
    }
    let parsed: FabricTokenResponse =
        serde_json::from_str(&body).map_err(|e| object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: format!("invalid OneLake Fabric workload token response JSON: {e}").into(),
        })?;
    let now = SystemTime::now();
    let ttl = parsed
        .expires_on
        .as_ref()
        .and_then(parse_json_u64)
        .map(|s| ttl_from_unix_secs(s, now))
        .or_else(|| {
            parsed
                .expires_in
                .as_ref()
                .and_then(parse_json_u64)
                .map(Duration::from_secs)
        })
        .or_else(|| jwt_remaining_ttl(&parsed.token, now));
    Ok(AcquiredToken {
        token: parsed.token,
        ttl,
        refreshable: true,
    })
}

async fn acquire_managed_identity_token(
    cfg: &ManagedIdentityConfig,
) -> object_store::Result<AcquiredToken> {
    let client = build_http_client(cfg.request_timeout, Some(cfg.connect_timeout))?;
    let mut url = Url::parse(&cfg.endpoint).map_err(|e| object_store::Error::Generic {
        store: "MicrosoftAzure",
        source: format!(
            "invalid Azure Managed Identity endpoint '{}': {e}",
            cfg.endpoint
        )
        .into(),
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
            pairs.append_pair("msi_res_id", msi_res_id);
        }
    }

    let mut req = client.get(url);
    match &cfg.auth {
        ManagedIdentityAuth::Imds => {
            req = req.header("Metadata", HeaderValue::from_static("true"));
        }
        ManagedIdentityAuth::IdentityHeader { header } => {
            req = req.header("X-IDENTITY-HEADER", header);
        }
        ManagedIdentityAuth::MsiSecret { secret } => {
            req = req.header("Secret", secret);
        }
    }

    let resp = req.send().await.map_err(|e| object_store::Error::Generic {
        store: "MicrosoftAzure",
        source: format!("Azure Managed Identity token request failed: {e}").into(),
    })?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: format!("Azure Managed Identity token request returned HTTP {status}: {body}")
                .into(),
        });
    }
    let parsed: OAuthTokenResponse =
        serde_json::from_str(&body).map_err(|e| object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: format!("invalid Azure Managed Identity token JSON: {e}").into(),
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
    if let Some(secs) = resp.expires_on.as_ref().and_then(parse_json_u64) {
        return Some(ttl_from_unix_secs(secs, now));
    }
    if let Some(raw) = resp.expires_on_str.as_deref() {
        let trimmed = raw.trim();
        if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
            let secs = dt.timestamp().max(0) as u64;
            return Some(ttl_from_unix_secs(secs, now));
        }
        for fmt in [
            "%Y-%m-%d %H:%M:%S%.f",
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%dT%H:%M:%S%.f",
            "%Y-%m-%dT%H:%M:%S",
        ] {
            if let Ok(naive) = NaiveDateTime::parse_from_str(trimmed, fmt) {
                let dt = DateTime::<Utc>::from_naive_utc_and_offset(naive, Utc);
                let secs = dt.timestamp().max(0) as u64;
                return Some(ttl_from_unix_secs(secs, now));
            }
        }
    }
    jwt_remaining_ttl(&resp.access_token, now)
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
        .map_err(|_| object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: "Azure CLI token request timed out".into(),
        })?
        .map_err(|e| object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: format!("failed to execute Azure CLI (`az`): {e}").into(),
        })?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: format!("Azure CLI token request failed: {}", stderr.trim()).into(),
        });
    }

    let parsed: AzureCliTokenResponse =
        serde_json::from_slice(&output.stdout).map_err(|e| object_store::Error::Generic {
            store: "MicrosoftAzure",
            source: format!("invalid Azure CLI token JSON: {e}").into(),
        })?;
    let ttl = parse_azure_cli_expiry(&parsed, SystemTime::now());
    Ok(AcquiredToken {
        token: parsed.access_token,
        ttl,
        refreshable: true,
    })
}

fn apply_azure_env_transport_options(
    mut builder: MicrosoftAzureBuilder,
) -> (MicrosoftAzureBuilder, bool) {
    let mut client_options = ClientOptions::new();
    let mut has_explicit_endpoint = false;
    for (key, value) in std::env::vars_os() {
        let (Ok(key), Ok(value)) = (key.into_string(), value.into_string()) else {
            continue;
        };
        let lower = key.to_ascii_lowercase();
        if let Some(stripped) = lower.strip_prefix("azure_") {
            if let Ok(client_key) = stripped.parse::<ClientConfigKey>() {
                client_options = client_options.with_config(client_key, value.clone());
                continue;
            }
            if let Ok(azure_key) = lower.parse::<AzureConfigKey>()
                && matches!(
                    azure_key,
                    AzureConfigKey::Endpoint | AzureConfigKey::DisableTagging
                )
            {
                if azure_key == AzureConfigKey::Endpoint {
                    has_explicit_endpoint = true;
                }
                builder = builder.with_config(azure_key, value);
            }
        } else if let Ok(client_key) = lower.parse::<ClientConfigKey>() {
            client_options = client_options.with_config(client_key, value);
        }
    }
    builder = builder
        .with_client_options(client_options)
        .with_retry(RetryConfig::default());
    (builder, has_explicit_endpoint)
}

/// Builds a [`MicrosoftAzure`] object store for `url`.
///
/// OneLake URLs (`*.fabric.microsoft.com`) use [`OneLakeCredentialProvider`] for dynamic
/// Entra bearer-token refresh and percent-decoded workspace container configuration.
/// Non-OneLake Azure Storage URLs keep `MicrosoftAzureBuilder::from_env()` unchanged.
pub async fn get_azure_object_store(url: &Url) -> object_store::Result<MicrosoftAzure> {
    if is_onelake_url(url) {
        let credentials: AzureCredentialProvider = Arc::new(OneLakeCredentialProvider::from_env()?);
        let (builder, has_explicit_endpoint) =
            apply_azure_env_transport_options(MicrosoftAzureBuilder::new());
        let builder = apply_onelake_url(builder, url, has_explicit_endpoint)?;
        return builder
            .with_credentials(credentials)
            .with_skip_signature(false)
            .build();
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

        let wspl =
            Url::parse("abfss://ws-1@ws1.z28.dfs.fabric.microsoft.com/lh/Tables/dbo/t").unwrap();
        assert!(is_onelake_url(&wspl));
        let parsed = parse_onelake_url(&wspl).unwrap();
        assert_eq!(parsed.account_name, "ws1.z28");
        assert_eq!(parsed.container_name, "ws-1");
        assert_eq!(
            parsed.endpoint.as_deref(),
            Some("https://ws1.z28.dfs.fabric.microsoft.com")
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
        let refresh_at = compute_refresh_instant(
            instant,
            Some(Duration::from_secs(20)),
            true,
            Duration::from_secs(300),
        )
        .unwrap();
        assert_eq!(refresh_at.duration_since(instant), Duration::from_secs(10));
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
    }

    #[tokio::test]
    async fn test_token_file_rotates_on_expiry_and_invalidation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let short_jwt = make_jwt_with_exp(now_secs + 1);
        std::fs::write(&path, &short_jwt).unwrap();

        let mut env = HashMap::new();
        env.insert(
            "AZURE_STORAGE_TOKEN_FILE".to_string(),
            path.to_string_lossy().to_string(),
        );
        let provider = OneLakeCredentialProvider::from_env_map(&env)
            .unwrap()
            .with_refresh_margin(Duration::from_secs(1));

        let first = provider.get_bearer_token().await.unwrap();
        assert_eq!(first, short_jwt);

        let next_jwt = make_jwt_with_exp(now_secs + 3600);
        std::fs::write(&path, &next_jwt).unwrap();
        tokio::time::sleep(Duration::from_millis(650)).await;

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
                    let expires_on = if n == 1 { now_secs + 1 } else { now_secs + 3600 };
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
        let provider = Arc::new(
            OneLakeCredentialProvider::from_env_map(&env)
                .unwrap()
                .with_refresh_margin(Duration::from_secs(1)),
        );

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

        // After proactive refresh window passes, token refreshes automatically
        tokio::time::sleep(Duration::from_millis(650)).await;
        assert_eq!(provider.get_bearer_token().await.unwrap(), "msi-tok-2");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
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
        assert!(debug_str.contains("cid-1"));

        assert_eq!(provider.get_bearer_token().await.unwrap(), "sp-tok-1");
        assert_eq!(provider.get_bearer_token().await.unwrap(), "sp-tok-1");
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        provider.invalidate();
        assert_eq!(provider.get_bearer_token().await.unwrap(), "sp-tok-2");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}
