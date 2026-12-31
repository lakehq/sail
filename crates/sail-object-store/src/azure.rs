// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use object_store::azure::{
    AzureConfigKey, AzureCredential, AzureCredentialProvider, MicrosoftAzure, MicrosoftAzureBuilder,
};
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
    ReqwestConnector,
};
use object_store::{ClientConfigKey, ClientOptions, CredentialProvider, RetryConfig};
use percent_encoding::percent_decode_str;
use reqwest::header::{AUTHORIZATION, HeaderValue};
use sail_common_datafusion::catalog::is_onelake_storage_host;
use tokio::sync::Mutex;
use url::Url;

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

fn credential_error(message: &'static str) -> object_store::Error {
    object_store::Error::Generic {
        store: "OneLake",
        source: message.into(),
    }
}

// object_store builds the token requests and manages their retries. Use a
// separate HTTP client so credentials never follow a redirect or pass through
// the storage 401 handler. Only metadata requests may use plain HTTP.
#[derive(Debug)]
struct TokenConnector;

impl HttpConnector for TokenConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let metadata = options
            .get_config_value(&ClientConfigKey::AllowHttp)
            .as_deref()
            == Some("true");
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(30));
        if metadata {
            builder = builder.no_proxy().connect_timeout(Duration::from_secs(1));
        } else {
            if let Some(url) = options.get_config_value(&ClientConfigKey::ProxyUrl) {
                let mut proxy = reqwest::Proxy::all(url)
                    .map_err(|_| credential_error("invalid OneLake token proxy URL"))?;
                if let Some(excludes) = options.get_config_value(&ClientConfigKey::ProxyExcludes) {
                    proxy = proxy.no_proxy(reqwest::NoProxy::from_string(&excludes));
                }
                builder = builder.proxy(proxy);
            }
            if let Some(pem) = options.get_config_value(&ClientConfigKey::ProxyCaCertificate) {
                let cert = reqwest::Certificate::from_pem(pem.as_bytes())
                    .map_err(|_| credential_error("invalid OneLake proxy certificate"))?;
                builder = builder.add_root_certificate(cert);
            }
        }
        let client = builder
            .build()
            .map_err(|_| credential_error("failed to build OneLake token client"))?;
        Ok(HttpClient::new(TokenClient(client)))
    }
}

#[derive(Debug)]
struct TokenClient(reqwest::Client);

#[async_trait]
impl HttpService for TokenClient {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let (parts, body) = request.into_parts();
        let body = body.as_bytes().ok_or_else(|| {
            HttpError::new(
                HttpErrorKind::Unknown,
                credential_error("unexpected streaming token request"),
            )
        })?;
        let map_error = |e: reqwest::Error| {
            HttpError::new(
                if e.is_timeout() {
                    HttpErrorKind::Timeout
                } else if e.is_connect() {
                    HttpErrorKind::Connect
                } else {
                    HttpErrorKind::Unknown
                },
                e.without_url(),
            )
        };
        let response = self
            .0
            .request(parts.method, parts.uri.to_string())
            .headers(parts.headers)
            .body(body.clone())
            .send()
            .await
            .map_err(map_error)?;
        let status = response.status();
        let headers = response.headers().clone();
        let mut result = HttpResponse::new(response.bytes().await.map_err(map_error)?.into());
        *result.status_mut() = status;
        *result.headers_mut() = headers;
        Ok(result)
    }
}

/// Adapts the Azure provider for both the OneLake catalog and object stores.
/// Token acquisition, caching and proactive refresh belong to object_store.
pub struct OneLakeCredentialProvider {
    builder: MicrosoftAzureBuilder,
    state: Mutex<ProviderState>,
    may_use_cli: bool,
    refreshable: bool,
}

struct ProviderState {
    provider: Option<AzureCredentialProvider>,
    // Used only to compare a rejected token with the last one handed out.
    issued: Option<Arc<AzureCredential>>,
}

impl Debug for OneLakeCredentialProvider {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OneLakeCredentialProvider")
            .finish_non_exhaustive()
    }
}

impl OneLakeCredentialProvider {
    pub fn from_env(workspace: &str) -> object_store::Result<Self> {
        Self::from_env_map(workspace, &utf8_env(std::env::vars_os()).collect())
    }

    fn from_env_map(workspace: &str, env: &HashMap<String, String>) -> object_store::Result<Self> {
        use AzureConfigKey as Key;
        // Start empty. Account keys, SAS, emulator and account/endpoint overrides
        // can belong to a different Azure store in the same process.
        let mut builder = MicrosoftAzureBuilder::new()
            .with_account("onelake")
            .with_container_name(workspace)
            .with_use_fabric_endpoint(true)
            .with_http_connector(TokenConnector);
        let vars: &[(AzureConfigKey, &[&str])] = &[
            (
                Key::ClientId,
                &["AZURE_STORAGE_CLIENT_ID", "AZURE_CLIENT_ID"],
            ),
            (
                Key::ClientSecret,
                &["AZURE_STORAGE_CLIENT_SECRET", "AZURE_CLIENT_SECRET"],
            ),
            (
                Key::AuthorityId,
                &[
                    "AZURE_STORAGE_TENANT_ID",
                    "AZURE_STORAGE_AUTHORITY_ID",
                    "AZURE_TENANT_ID",
                    "AZURE_AUTHORITY_ID",
                ],
            ),
            (
                Key::AuthorityHost,
                &["AZURE_STORAGE_AUTHORITY_HOST", "AZURE_AUTHORITY_HOST"],
            ),
            (Key::FederatedTokenFile, &["AZURE_FEDERATED_TOKEN_FILE"]),
            (
                Key::MsiEndpoint,
                &[
                    "IDENTITY_ENDPOINT",
                    "AZURE_MSI_ENDPOINT",
                    "AZURE_IDENTITY_ENDPOINT",
                    "AZURE_IMDS_ENDPOINT",
                ],
            ),
            (Key::ObjectId, &["AZURE_OBJECT_ID"]),
            (Key::MsiResourceId, &["AZURE_MSI_RESOURCE_ID"]),
            (
                Key::FabricTokenServiceUrl,
                &["AZURE_FABRIC_TOKEN_SERVICE_URL", "FABRIC_TOKEN_SERVICE_URL"],
            ),
            (
                Key::FabricWorkloadHost,
                &[
                    "AZURE_FABRIC_WORKLOAD_HOST",
                    "FABRIC_WORKLOAD_HOST",
                    "AZURE_FABRIC_HOST",
                ],
            ),
            (
                Key::FabricSessionToken,
                &["AZURE_FABRIC_SESSION_TOKEN", "FABRIC_SESSION_TOKEN"],
            ),
            (
                Key::FabricClusterIdentifier,
                &[
                    "AZURE_FABRIC_CLUSTER_IDENTIFIER",
                    "FABRIC_CLUSTER_IDENTIFIER",
                    "AZURE_FABRIC_CLUSTER_ID",
                ],
            ),
            (
                Key::Client(ClientConfigKey::ProxyUrl),
                &["AZURE_PROXY_URL", "PROXY_URL"],
            ),
            (
                Key::Client(ClientConfigKey::ProxyExcludes),
                &["AZURE_PROXY_EXCLUDES", "PROXY_EXCLUDES", "NO_PROXY"],
            ),
            (
                Key::Client(ClientConfigKey::ProxyCaCertificate),
                &["AZURE_PROXY_CA_CERTIFICATE", "PROXY_CA_CERTIFICATE"],
            ),
        ];
        for &(key, names) in vars {
            if let Some(mut value) = env_var(env, names) {
                if key == Key::AuthorityHost {
                    validate_token_endpoint(&value, true)?;
                    value.truncate(value.trim_end_matches('/').len());
                } else if key == Key::FabricTokenServiceUrl {
                    validate_token_endpoint(&value, false)?;
                }
                builder = builder.with_config(key, value);
            }
        }
        let kind = env_var(
            env,
            &["AZURE_STORAGE_CREDENTIAL_TYPE", "AZURE_CREDENTIAL_TYPE"],
        )
        .unwrap_or_else(|| "auto".into())
        .to_ascii_lowercase();
        let kind = match kind.as_str() {
            // These are choices for ordinary Azure stores only.
            "access_key" | "sas_token" => "auto",
            other => other,
        };
        let cli = env_var(env, &["AZURE_STORAGE_USE_AZURE_CLI", "AZURE_USE_AZURE_CLI"])
            .is_some_and(|value| parse_env_bool(&value));
        builder = builder.with_credential_type(kind).with_use_azure_cli(cli);
        let fabric = kind == "auto"
            && [
                Key::FabricTokenServiceUrl,
                Key::FabricWorkloadHost,
                Key::FabricSessionToken,
                Key::FabricClusterIdentifier,
            ]
            .iter()
            .all(|k| builder.get_config_value(k).is_some());
        let token = env_var(env, &["AZURE_STORAGE_TOKEN", "AZURE_ACCESS_TOKEN"]);
        let refreshable = fabric || token.is_none() || !matches!(kind, "auto" | "bearer_token");
        // On a Fabric 401, rebuild without the rejected initial token.
        let mut initial = builder.clone();
        if let Some(token) = token {
            initial = initial.with_bearer_token_authorization(token);
        }
        let provider = Self::build_provider(initial)?;
        Ok(Self {
            builder,
            state: Mutex::new(ProviderState {
                provider: Some(provider),
                issued: None,
            }),
            may_use_cli: kind == "azure_cli" || (kind == "auto" && cli),
            refreshable,
        })
    }

    fn build_provider(
        builder: MicrosoftAzureBuilder,
    ) -> object_store::Result<AzureCredentialProvider> {
        builder
            .build()
            .map(|store| Arc::clone(store.credentials()))
            .map_err(|_| credential_error("invalid OneLake Azure credential configuration"))
    }

    pub async fn invalidate_if_matching(&self, rejected: &str) {
        if !self.refreshable {
            return;
        }
        let mut state = self.state.lock().await;
        if matches!(state.issued.as_deref(), Some(AzureCredential::BearerToken(token)) if token == rejected)
        {
            state.provider = None;
            state.issued = None;
        }
    }

    pub async fn get_bearer_token(&self) -> object_store::Result<String> {
        match self.get_credential().await?.as_ref() {
            AzureCredential::BearerToken(token) => Ok(token.clone()),
            _ => Err(credential_error("OneLake requires an Entra bearer token")),
        }
    }
}

#[async_trait]
impl CredentialProvider for OneLakeCredentialProvider {
    type Credential = AzureCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AzureCredential>> {
        let mut state = self.state.lock().await;
        if state.provider.is_none() {
            state.provider = Some(Self::build_provider(self.builder.clone())?);
        }
        let provider = state
            .provider
            .as_ref()
            .ok_or_else(|| credential_error("missing OneLake provider"))?;
        // The upstream CLI provider invokes std::process::Command synchronously.
        let credential = if self.may_use_cli {
            let provider = Arc::clone(provider);
            let fetch = tokio::task::spawn_blocking(move || {
                tokio::runtime::Handle::current().block_on(provider.get_credential())
            });
            tokio::time::timeout(Duration::from_secs(30), fetch)
                .await
                .map_err(|_| credential_error("OneLake credential request timed out"))?
                .map_err(|_| credential_error("OneLake credential task failed"))?
        } else {
            provider.get_credential().await
        }
        .map_err(|_| credential_error("failed to obtain OneLake Entra credentials"))?;
        if !matches!(credential.as_ref(), AzureCredential::BearerToken(token) if !token.trim().is_empty())
        {
            return Err(credential_error("OneLake requires an Entra bearer token"));
        }
        state.issued = Some(Arc::clone(&credential));
        Ok(credential)
    }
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
        self.credentials.invalidate_if_matching(rejected).await;
        let Some(mut retry) = retry else {
            return Ok(response);
        };
        if !self.credentials.refreshable {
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
            self.credentials.invalidate_if_matching(&token).await;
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
        let builder = apply_onelake_url(onelake_transport_builder(std::env::vars_os()), url)?;
        let workspace = builder
            .get_config_value(&AzureConfigKey::ContainerName)
            .ok_or_else(|| credential_error("missing OneLake workspace"))?;
        let credentials = Arc::new(OneLakeCredentialProvider::from_env(&workspace)?);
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

    async fn serve(app: Router) -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        addr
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

        let provider = OneLakeCredentialProvider::from_env_map("ws", &env).unwrap();
        let debug_str = format!("{provider:?}");
        assert!(!debug_str.contains("entra-token-123"));

        let token = provider.get_bearer_token().await.unwrap();
        assert_eq!(token, "entra-token-123");
        provider.invalidate_if_matching(&token).await;
        assert_eq!(provider.get_bearer_token().await.unwrap(), token);
        assert!(!provider.refreshable);
    }

    #[tokio::test]
    async fn managed_identity_bypasses_the_storage_proxy_and_account_key() {
        let app = Router::new().route(
            "/identity",
            get(|| async { r#"{"access_token":"managed","expires_on":"4102444800"}"# }),
        );
        let addr = serve(app).await;
        let env = HashMap::from([
            ("AZURE_STORAGE_ACCOUNT_KEY".into(), "dGVzdA==".into()),
            ("AZURE_CREDENTIAL_TYPE".into(), "access_key".into()),
            ("AZURE_PROXY_URL".into(), "http://127.0.0.1:1".into()),
            (
                "IDENTITY_ENDPOINT".into(),
                format!("http://{addr}/identity"),
            ),
        ]);
        let provider = OneLakeCredentialProvider::from_env_map("ws", &env).unwrap();
        assert_eq!(provider.get_bearer_token().await.unwrap(), "managed");
    }

    #[tokio::test]
    async fn fabric_refresh_omits_the_rejected_initial_token() {
        let addr = serve(Router::new().route("/fabric", get(|| async { "renewed" }))).await;
        // The fixture JWT expires in 2100.
        let token = "header.eyJleHAiOjQxMDI0NDQ4MDB9.signature";
        let env = HashMap::from([
            ("AZURE_STORAGE_TOKEN".into(), token.into()),
            (
                "FABRIC_TOKEN_SERVICE_URL".into(),
                format!("http://{addr}/fabric"),
            ),
            ("FABRIC_WORKLOAD_HOST".into(), "host".into()),
            ("FABRIC_SESSION_TOKEN".into(), "session".into()),
            ("FABRIC_CLUSTER_IDENTIFIER".into(), "cluster".into()),
        ]);
        let provider = OneLakeCredentialProvider::from_env_map("ws", &env).unwrap();
        assert_eq!(provider.get_bearer_token().await.unwrap(), token);
        provider.invalidate_if_matching(token).await;
        assert_eq!(provider.get_bearer_token().await.unwrap(), "renewed");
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
                assert!(OneLakeCredentialProvider::from_env_map("ws", &env).is_err());
                env.insert("AZURE_CREDENTIAL_TYPE".into(), kind.into());
                assert!(OneLakeCredentialProvider::from_env_map("ws", &env).is_err());
                env.insert(key.into(), "https://example.org/".into());
                assert!(OneLakeCredentialProvider::from_env_map("ws", &env).is_ok());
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
        let addr = serve(app).await;

        let env = HashMap::from([
            ("AZURE_CLIENT_ID".into(), "client".into()),
            ("AZURE_CLIENT_SECRET".into(), "secret".into()),
            ("AZURE_TENANT_ID".into(), "tenant".into()),
            ("AZURE_AUTHORITY_HOST".into(), format!("http://{addr}")),
        ]);
        let provider = OneLakeCredentialProvider::from_env_map("ws", &env).unwrap();
        let error = provider.get_bearer_token().await.unwrap_err();
        assert!(!format!("{error:?}").contains("secret"));
        assert_eq!(hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn storage_401_refreshes_only_the_rejected_token_and_retries_only_reads() {
        use object_store::ObjectStoreExt;
        use object_store::path::Path;
        use reqwest::{Method, StatusCode};

        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let observed = Arc::clone(&requests);
        let calls = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route(
                "/tenant/oauth2/v2.0/token",
                post(move || {
                    let n = calls.fetch_add(1, Ordering::SeqCst);
                    async move {
                        let token = [
                            "old",
                            "rotated",
                            "rejected",
                            "rejected",
                            "write",
                            "forbidden",
                            "unused",
                        ][n];
                        format!(r#"{{"access_token":"{token}","expires_in":3600}}"#)
                    }
                }),
            )
            .fallback(move |method: Method, headers: axum::http::HeaderMap| {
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
        let addr = serve(app).await;

        let env = HashMap::from([
            ("AZURE_CLIENT_ID".into(), "client".into()),
            ("AZURE_CLIENT_SECRET".into(), "secret".into()),
            ("AZURE_TENANT_ID".into(), "tenant".into()),
            ("AZURE_AUTHORITY_HOST".into(), format!("http://{addr}")),
        ]);
        let credentials = Arc::new(OneLakeCredentialProvider::from_env_map("ws", &env).unwrap());
        let builder = MicrosoftAzureBuilder::new()
            .with_account("onelake")
            .with_container_name("workspace")
            .with_endpoint(format!("http://{addr}"))
            .with_allow_http(true);
        let store = build_onelake_store(builder, Arc::clone(&credentials)).unwrap();
        let path = Path::from("file");
        assert_eq!(credentials.get_bearer_token().await.unwrap(), "old");
        let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(bytes.as_ref(), b"data");

        // The second rejection must also clear the cached token.
        credentials.invalidate_if_matching("rotated").await;
        assert!(matches!(
            store.head(&path).await,
            Err(object_store::Error::Unauthenticated { .. })
        ));
        assert!(matches!(
            store.put(&path, "data".into()).await,
            Err(object_store::Error::Unauthenticated { .. })
        ));
        assert!(matches!(
            store.get(&path).await,
            Err(object_store::Error::PermissionDenied { .. })
        ));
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
        let addr = serve(app).await;

        let mut env = HashMap::new();
        env.insert("AZURE_CLIENT_ID".to_string(), "cid-1".to_string());
        env.insert(
            "AZURE_CLIENT_SECRET".to_string(),
            "super-secret-value".to_string(),
        );
        env.insert("AZURE_TENANT_ID".to_string(), "tenant-1".to_string());
        env.insert("AZURE_AUTHORITY_HOST".to_string(), format!("http://{addr}"));

        let provider = OneLakeCredentialProvider::from_env_map("ws", &env).unwrap();
        let debug_str = format!("{provider:?}");
        assert!(!debug_str.contains("super-secret-value"));

        assert!(!debug_str.contains("cid-1"));
        assert!(!debug_str.contains("tenant-1"));
        assert!(!debug_str.contains(&addr.to_string()));

        assert_eq!(provider.get_bearer_token().await.unwrap(), "sp-tok-1");
        assert_eq!(provider.get_bearer_token().await.unwrap(), "sp-tok-1");
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        provider.invalidate_if_matching("sp-tok-1").await;
        let requests = (0..32).map(|_| provider.get_bearer_token());
        let tokens = futures::future::try_join_all(requests).await.unwrap();
        assert!(tokens.iter().all(|token| token == "sp-tok-2"));
        provider.invalidate_if_matching("sp-tok-1").await;
        assert_eq!(provider.get_bearer_token().await.unwrap(), "sp-tok-2");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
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
}
