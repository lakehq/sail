// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/d7dea29162451fd00b9579e3d7fb546d95fb5e4a/crates/catalog-unity/src/credential.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025

use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::process::Command;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use reqwest::header::{ACCEPT, HeaderValue};
use reqwest::{Client, Method, Response};
use sail_catalog::credentials::CatalogCredentials;
use sail_catalog::error::{CatalogError, CatalogResult};
use serde::Deserialize;
use serde::de::DeserializeOwned;

use crate::provider::{CONNECT_TIMEOUT, REQUEST_TIMEOUT};
use crate::token::{TemporaryToken, TokenCache};

// https://learn.microsoft.com/en-us/azure/databricks/dev-tools/api/latest/authentication

const DATABRICKS_RESOURCE_SCOPE: &str = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d";
const DATABRICKS_WORKSPACE_SCOPE: &str = "all-apis";
const CONTENT_TYPE_JSON: &str = "application/json";
const MSI_SECRET_ENV_KEY: &str = "IDENTITY_HEADER";
const MSI_API_VERSION: &str = "2019-08-01";

/// A list of known Azure authority hosts
pub mod authority_hosts {
    #[expect(unused)]
    /// China-based Azure Authority Host
    pub const AZURE_CHINA: &str = "https://login.chinacloudapi.cn";
    #[expect(unused)]
    /// Germany-based Azure Authority Host
    pub const AZURE_GERMANY: &str = "https://login.microsoftonline.de";
    #[expect(unused)]
    /// US Government Azure Authority Host
    pub const AZURE_GOVERNMENT: &str = "https://login.microsoftonline.us";
    /// Public Cloud Azure Authority Host
    pub const AZURE_PUBLIC_CLOUD: &str = "https://login.microsoftonline.com";
}

/// Trait for providing authorization tokens for catalog requests
#[async_trait::async_trait]
pub trait TokenCredential: std::fmt::Debug + Send + Sync + 'static {
    /// get the token
    async fn fetch_token(&self, client: &Client) -> CatalogResult<TemporaryToken<String>>;
}

/// Provides credentials for use when signing requests
pub enum CredentialProvider {
    /// static bearer token
    BearerToken(String),

    /// a credential to fetch expiring auth tokens, and the configured value of the
    /// `User-Agent` header of the requests for the tokens, or `None` for the default
    /// of the requests to the catalog
    TokenCredential(TokenCache<String>, Option<String>, Box<dyn TokenCredential>),
}

// The trait requires `Debug`, and a static token is usable exactly as it is printed, so it does
// not reach the output. The cached token and the client secret of a token credential are redacted
// where they are held, so the credential prints itself.
impl Debug for CredentialProvider {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BearerToken(_) => f.debug_tuple("BearerToken").field(&"[REDACTED]").finish(),
            Self::TokenCredential(cache, _, credential) => f
                .debug_tuple("TokenCredential")
                .field(cache)
                .field(credential)
                .finish(),
        }
    }
}

const MAX_CACHED_OAUTH_CLIENTS: usize = 16;

static OAUTH_CLIENTS: LazyLock<Mutex<HashMap<HeaderValue, Client>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn build_oauth_client(user_agent: HeaderValue) -> CatalogResult<Client> {
    Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(REQUEST_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(user_agent)
        .build()
        .map_err(|e| CatalogError::External(format!("Failed to build OAuth client: {e}")))
}

fn get_or_insert_oauth_client<F>(
    cache: &Mutex<HashMap<HeaderValue, Client>>,
    user_agent: Option<&str>,
    build: F,
) -> CatalogResult<Client>
where
    F: FnOnce(HeaderValue) -> CatalogResult<Client>,
{
    let user_agent = crate::config::user_agent_header_or_default(user_agent)?;
    if let Some(client) = cache
        .lock()
        .ok()
        .and_then(|clients| clients.get(&user_agent).cloned())
    {
        return Ok(client);
    }
    let client = build(user_agent.clone())?;
    if let Ok(mut clients) = cache.lock() {
        if let Some(existing) = clients.get(&user_agent) {
            return Ok(existing.clone());
        }
        if clients.len() < MAX_CACHED_OAUTH_CLIENTS {
            clients.insert(user_agent, client.clone());
        }
    }
    Ok(client)
}

fn oauth_client(user_agent: Option<&str>) -> CatalogResult<Client> {
    get_or_insert_oauth_client(&OAUTH_CLIENTS, user_agent, build_oauth_client)
}

#[async_trait::async_trait]
impl CatalogCredentials for CredentialProvider {
    async fn retrieve(&self) -> CatalogResult<Option<String>> {
        match self {
            CredentialProvider::BearerToken(token) => Ok(Some(token.clone())),
            CredentialProvider::TokenCredential(cache, user_agent, cred) => {
                let token = cache
                    .get_or_insert_with(|| async {
                        let oauth_client = oauth_client(user_agent.as_deref())?;
                        cred.fetch_token(&oauth_client).await
                    })
                    .await?;
                Ok(Some(token))
            }
        }
    }
}

#[derive(Deserialize, Debug)]
struct TokenResponse {
    access_token: String,
    expires_in: u64,
}

/// The same thing as the azure oauth provider, but uses the databricks api to
/// get tokens directly from the workspace.
#[derive(Clone)]
pub struct WorkspaceOAuthProvider {
    token_url: String,
    client_id: String,
    client_secret: String,
}

// The client secret is usable exactly as it is printed, so it is kept out of the debug output
// that the `TokenCredential` trait requires.
impl Debug for WorkspaceOAuthProvider {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkspaceOAuthProvider")
            .field("token_url", &self.token_url)
            .field("client_id", &self.client_id)
            .field("client_secret", &"[REDACTED]")
            .finish()
    }
}

async fn non200_or_json<T: DeserializeOwned>(response: Response) -> CatalogResult<T> {
    if !response.status().is_success() {
        response
            .json()
            .await
            .map_err(|e| CatalogError::InvalidArgument(format!("Invalid credentials: {e}")))
    } else {
        Ok(response
            .json()
            .await
            .map_err(|e| CatalogError::External(format!("Failed to parse token response: {e}")))?)
    }
}

impl WorkspaceOAuthProvider {
    /// Creates a provider for the workspace of the given URL.
    ///
    /// The token endpoint is at the root of the workspace host, so the path of the URL
    /// (e.g. `/api/2.1/unity-catalog`) is ignored.
    pub fn new(
        client_id: impl Into<String>,
        client_secret: impl Into<String>,
        workspace_url: impl Into<String>,
    ) -> Self {
        let workspace_url = workspace_url.into();
        let workspace_host = match reqwest::Url::parse(&workspace_url) {
            Ok(url) if url.has_host() => url.origin().ascii_serialization(),
            _ => workspace_url.trim_end_matches('/').to_string(),
        };
        Self {
            token_url: format!("{workspace_host}/oidc/v1/token"),
            client_id: client_id.into(),
            client_secret: client_secret.into(),
        }
    }
}

#[async_trait::async_trait]
impl TokenCredential for WorkspaceOAuthProvider {
    async fn fetch_token(&self, client: &Client) -> CatalogResult<TemporaryToken<String>> {
        let response = client
            .request(Method::POST, &self.token_url)
            .header(ACCEPT, HeaderValue::from_static(CONTENT_TYPE_JSON))
            .form(&[
                ("client_id", self.client_id.as_str()),
                ("client_secret", self.client_secret.as_str()),
                ("scope", DATABRICKS_WORKSPACE_SCOPE),
                ("grant_type", "client_credentials"),
            ])
            .send()
            .await
            .map_err(|e| CatalogError::External(format!("Failed to fetch token: {e}")))?;

        let response: TokenResponse = non200_or_json(response).await?;

        Ok(TemporaryToken {
            token: response.access_token,
            expiry: Some(Instant::now() + Duration::from_secs(response.expires_in)),
        })
    }
}

/// Encapsulates the logic to perform an OAuth token challenge
#[derive(Clone)]
pub struct ClientSecretOAuthProvider {
    token_url: String,
    client_id: String,
    client_secret: String,
}

// The client secret is usable exactly as it is printed, so it is kept out of the debug output
// that the `TokenCredential` trait requires.
impl Debug for ClientSecretOAuthProvider {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientSecretOAuthProvider")
            .field("token_url", &self.token_url)
            .field("client_id", &self.client_id)
            .field("client_secret", &"[REDACTED]")
            .finish()
    }
}

impl ClientSecretOAuthProvider {
    /// Create a new [`ClientSecretOAuthProvider`] for an azure backed store
    pub fn new(
        client_id: impl Into<String>,
        client_secret: impl Into<String>,
        authority_id: impl AsRef<str>,
        authority_host: Option<impl Into<String>>,
    ) -> Self {
        let authority_host = authority_host
            .map(|h| h.into())
            .unwrap_or_else(|| authority_hosts::AZURE_PUBLIC_CLOUD.to_owned());

        Self {
            token_url: format!(
                "{authority_host}/{}/oauth2/v2.0/token",
                authority_id.as_ref()
            ),
            client_id: client_id.into(),
            client_secret: client_secret.into(),
        }
    }
}

#[async_trait::async_trait]
impl TokenCredential for ClientSecretOAuthProvider {
    /// Fetch a token
    async fn fetch_token(&self, client: &Client) -> CatalogResult<TemporaryToken<String>> {
        let response = client
            .request(Method::POST, &self.token_url)
            .header(ACCEPT, HeaderValue::from_static(CONTENT_TYPE_JSON))
            .form(&[
                ("client_id", self.client_id.as_str()),
                ("client_secret", self.client_secret.as_str()),
                ("scope", &format!("{DATABRICKS_RESOURCE_SCOPE}/.default")),
                ("grant_type", "client_credentials"),
            ])
            .send()
            .await
            .map_err(|e| CatalogError::External(format!("Failed to fetch token: {e}")))?;

        let response: TokenResponse = non200_or_json(response).await?;

        Ok(TemporaryToken {
            token: response.access_token,
            expiry: Some(Instant::now() + Duration::from_secs(response.expires_in)),
        })
    }
}

mod az_cli_date_format {
    use chrono::{DateTime, TimeZone};
    use serde::{self, Deserialize, Deserializer};

    pub fn deserialize<'de, D>(deserializer: D) -> Result<DateTime<chrono::Local>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        // expiresOn from azure cli uses the local timezone
        let date = chrono::NaiveDateTime::parse_from_str(&s, "%Y-%m-%d %H:%M:%S.%6f")
            .map_err(serde::de::Error::custom)?;
        chrono::Local
            .from_local_datetime(&date)
            .single()
            .ok_or(serde::de::Error::custom(
                "azure cli returned ambiguous expiry date",
            ))
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AzureCliTokenResponse {
    pub access_token: String,
    #[serde(with = "az_cli_date_format")]
    pub expires_on: chrono::DateTime<chrono::Local>,
    pub token_type: String,
}

/// Credential for acquiring access tokens via the Azure CLI
#[derive(Default, Debug)]
pub struct AzureCliCredential {
    _private: (),
}

impl AzureCliCredential {
    /// Create a new instance of [`AzureCliCredential`]
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait::async_trait]
impl TokenCredential for AzureCliCredential {
    /// Fetch a token
    async fn fetch_token(&self, _client: &Client) -> CatalogResult<TemporaryToken<String>> {
        // on window az is a cmd, and it should be called like this
        // see https://doc.rust-lang.org/nightly/std/process/struct.Command.html
        let program = if cfg!(target_os = "windows") {
            "cmd"
        } else {
            "az"
        };
        let mut args = Vec::new();
        if cfg!(target_os = "windows") {
            args.push("/C");
            args.push("az");
        }
        args.push("account");
        args.push("get-access-token");
        args.push("--output");
        args.push("json");
        args.push("--resource");
        args.push(DATABRICKS_RESOURCE_SCOPE);

        match Command::new(program).args(args).output() {
            Ok(az_output) if az_output.status.success() => {
                let output = std::str::from_utf8(&az_output.stdout).map_err(|e| {
                    CatalogError::External(format!(
                        "Azure CLI az response is not a valid utf-8 string: {e}"
                    ))
                })?;

                let token_response = serde_json::from_str::<AzureCliTokenResponse>(output)
                    .map_err(|err| {
                        CatalogError::External(format!(
                            "Azure CLI failed serializing token response: {err:?}"
                        ))
                    })?;
                if !token_response.token_type.eq_ignore_ascii_case("bearer") {
                    return Err(CatalogError::External(format!(
                        "Got unexpected token type from Azure CLI: {0}",
                        token_response.token_type
                    )));
                }
                let duration =
                    token_response.expires_on.naive_local() - chrono::Local::now().naive_local();
                Ok(TemporaryToken {
                    token: token_response.access_token,
                    expiry: Some(
                        Instant::now()
                            + duration.to_std().map_err(|e| {
                                CatalogError::External(format!(
                                    "Azure CLI az returned invalid lifetime: {e}"
                                ))
                            })?,
                    ),
                })
            }
            Ok(az_output) => {
                let message = String::from_utf8_lossy(&az_output.stderr);
                Err(CatalogError::External(format!("Azure CLI: {message}")))
            }
            Err(e) => match e.kind() {
                std::io::ErrorKind::NotFound => Err(CatalogError::External(format!(
                    "Azure CLI not installed: {e}"
                ))),
                error_kind => Err(CatalogError::External(format!(
                    "Azure CLI io error: {error_kind}"
                ))),
            },
        }
    }
}

/// Credential for using workload identity federation
///
/// <https://learn.microsoft.com/en-us/azure/active-directory/develop/workload-identity-federation>
#[derive(Debug)]
pub struct WorkloadIdentityOAuthProvider {
    token_url: String,
    client_id: String,
    federated_token_file: String,
}

impl WorkloadIdentityOAuthProvider {
    /// Create a new [`WorkloadIdentityOAuthProvider`]
    pub fn new(
        client_id: impl Into<String>,
        federated_token_file: impl Into<String>,
        tenant_id: impl AsRef<str>,
        authority_host: Option<String>,
    ) -> Self {
        let authority_host =
            authority_host.unwrap_or_else(|| authority_hosts::AZURE_PUBLIC_CLOUD.to_owned());

        Self {
            token_url: format!("{authority_host}/{}/oauth2/v2.0/token", tenant_id.as_ref()),
            client_id: client_id.into(),
            federated_token_file: federated_token_file.into(),
        }
    }
}

#[async_trait::async_trait]
impl TokenCredential for WorkloadIdentityOAuthProvider {
    /// Fetch a token
    async fn fetch_token(&self, client: &Client) -> CatalogResult<TemporaryToken<String>> {
        let token_str = std::fs::read_to_string(&self.federated_token_file).map_err(|e| {
            CatalogError::InvalidArgument(format!(
                "failed reading federated token file {}: {e}",
                self.federated_token_file
            ))
        })?;

        // https://learn.microsoft.com/en-us/azure/active-directory/develop/v2-oauth2-client-creds-grant-flow#third-case-access-token-request-with-a-federated-credential
        let response = client
            .request(Method::POST, &self.token_url)
            .header(ACCEPT, HeaderValue::from_static(CONTENT_TYPE_JSON))
            .form(&[
                ("client_id", self.client_id.as_str()),
                (
                    "client_assertion_type",
                    "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
                ),
                ("client_assertion", token_str.as_str()),
                ("scope", &format!("{DATABRICKS_RESOURCE_SCOPE}/.default")),
                ("grant_type", "client_credentials"),
            ])
            .send()
            .await
            .map_err(|e| CatalogError::External(format!("Failed to fetch token: {e}")))?;

        let response: TokenResponse = non200_or_json(response).await?;

        Ok(TemporaryToken {
            token: response.access_token,
            expiry: Some(Instant::now() + Duration::from_secs(response.expires_in)),
        })
    }
}

fn expires_in_string<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: serde::de::Deserializer<'de>,
{
    let v = String::deserialize(deserializer)?;
    v.parse::<u64>().map_err(serde::de::Error::custom)
}

// NOTE: expires_on is a String version of unix epoch time, not an integer.
// <https://learn.microsoft.com/en-gb/azure/active-directory/managed-identities-azure-resources/how-to-use-vm-token#get-a-token-using-http>
#[derive(Debug, Clone, Deserialize)]
struct MsiTokenResponse {
    pub access_token: String,
    #[serde(deserialize_with = "expires_in_string")]
    pub expires_in: u64,
}

/// Attempts authentication using a managed identity that has been assigned to the deployment environment.
///
/// This authentication type works in Azure VMs, App Service and Azure Functions applications, as well as the Azure Cloud Shell
/// <https://learn.microsoft.com/en-gb/azure/active-directory/managed-identities-azure-resources/how-to-use-vm-token#get-a-token-using-http>
#[derive(Debug)]
pub struct ImdsManagedIdentityOAuthProvider {
    msi_endpoint: String,
    client_id: Option<String>,
    object_id: Option<String>,
    msi_res_id: Option<String>,
}

impl ImdsManagedIdentityOAuthProvider {
    /// Create a new [`ImdsManagedIdentityOAuthProvider`] for an azure backed store
    pub fn new(
        client_id: Option<String>,
        object_id: Option<String>,
        msi_res_id: Option<String>,
        msi_endpoint: Option<String>,
    ) -> Self {
        let msi_endpoint = msi_endpoint
            .unwrap_or_else(|| "http://169.254.169.254/metadata/identity/oauth2/token".to_owned());

        Self {
            msi_endpoint,
            client_id,
            object_id,
            msi_res_id,
        }
    }

    async fn fetch_token_with_identity_header(
        &self,
        client: &Client,
        identity_header: Option<&str>,
    ) -> Result<TemporaryToken<String>, CatalogError> {
        let resource_scope = format!("{DATABRICKS_RESOURCE_SCOPE}/.default");
        let mut query_items = vec![
            ("api-version", MSI_API_VERSION),
            ("resource", &resource_scope),
        ];

        let mut identity = None;
        if let Some(client_id) = &self.client_id {
            identity = Some(("client_id", client_id));
        }
        if let Some(object_id) = &self.object_id {
            identity = Some(("object_id", object_id));
        }
        if let Some(msi_res_id) = &self.msi_res_id {
            identity = Some(("msi_res_id", msi_res_id));
        }
        if let Some((key, value)) = identity {
            query_items.push((key, value));
        }

        let mut builder = client
            .request(Method::GET, &self.msi_endpoint)
            .header("metadata", "true")
            .query(&query_items);

        if let Some(value) = identity_header {
            builder = builder.header("x-identity-header", value);
        };

        let response = builder
            .send()
            .await
            .map_err(|e| CatalogError::External(format!("Failed to fetch token: {e}")))?;

        let response: MsiTokenResponse = non200_or_json(response).await?;

        Ok(TemporaryToken {
            token: response.access_token,
            expiry: Some(Instant::now() + Duration::from_secs(response.expires_in)),
        })
    }
}

#[async_trait::async_trait]
impl TokenCredential for ImdsManagedIdentityOAuthProvider {
    /// Fetch a token
    async fn fetch_token(&self, client: &Client) -> Result<TemporaryToken<String>, CatalogError> {
        let identity_header = std::env::var(MSI_SECRET_ENV_KEY).ok();
        self.fetch_token_with_identity_header(client, identity_header.as_deref())
            .await
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use reqwest::Client;
    use tempfile::NamedTempFile;
    use wiremock::matchers::{body_string_contains, header, method, path, path_regex, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;

    #[test]
    fn debug_output_hides_the_bearer_token() {
        let credentials = CredentialProvider::BearerToken("s3cr3t-token".to_string());
        let output = format!("{credentials:?}");
        assert!(
            !output.contains("s3cr3t-token"),
            "unexpected debug output: {output}"
        );
    }

    #[test]
    fn debug_output_hides_the_client_secret() {
        let workspace = WorkspaceOAuthProvider::new("client", "s3cr3t-secret", "https://host");
        let client =
            ClientSecretOAuthProvider::new("client", "s3cr3t-secret", "authority", None::<String>);
        for output in [format!("{workspace:?}"), format!("{client:?}")] {
            assert!(
                !output.contains("s3cr3t-secret") && output.contains("client"),
                "unexpected debug output: {output}"
            );
        }
    }

    #[tokio::test]
    async fn test_workspace_oauth_token_url_is_at_the_workspace_host() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oidc/v1/token"))
            .and(body_string_contains("grant_type=client_credentials"))
            .and(body_string_contains("scope=all-apis"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "workspace-token",
                "token_type": "Bearer",
                "expires_in": 3600
            })))
            .expect(3)
            .mount(&server)
            .await;

        let client = Client::new();
        for workspace_url in [
            format!("{}/api/2.1/unity-catalog", server.uri()),
            format!("{}/", server.uri()),
            server.uri(),
        ] {
            let provider = WorkspaceOAuthProvider::new("client", "secret", workspace_url);
            let token = provider.fetch_token(&client).await.unwrap();
            assert_eq!(token.token, "workspace-token");
        }

        let provider = WorkspaceOAuthProvider::new(
            "client",
            "secret",
            "https://dbc-1.cloud.databricks.com/api/2.1/unity-catalog",
        );
        assert_eq!(
            provider.token_url,
            "https://dbc-1.cloud.databricks.com/oidc/v1/token"
        );
    }

    #[tokio::test]
    async fn debug_output_hides_a_cached_token() {
        let cache = TokenCache::default();
        let token = cache
            .get_or_insert_with(|| async {
                Ok::<_, CatalogError>(TemporaryToken {
                    token: "s3cr3t-token".to_string(),
                    expiry: None,
                })
            })
            .await
            .unwrap();
        assert_eq!(token, "s3cr3t-token");

        let credentials =
            CredentialProvider::TokenCredential(cache, None, Box::new(AzureCliCredential::new()));
        let output = format!("{credentials:?}");
        assert!(
            !output.contains("s3cr3t-token"),
            "unexpected debug output: {output}"
        );
    }

    #[tokio::test]
    async fn test_managed_identity() {
        let server = MockServer::start().await;
        let client = Client::new();

        Mock::given(method("GET"))
            .and(path("/metadata/identity/oauth2/token"))
            .and(query_param("client_id", "client_id"))
            .and(header("x-identity-header", "env-secret"))
            .and(header("metadata", "true"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "TOKEN",
                "refresh_token": "",
                "expires_in": "3599",
                "expires_on": "1506484173",
                "not_before": "1506480273",
                "resource": "https://management.azure.com/",
                "token_type": "Bearer"
            })))
            .mount(&server)
            .await;

        let credential = ImdsManagedIdentityOAuthProvider::new(
            Some("client_id".into()),
            None,
            None,
            Some(format!("{}/metadata/identity/oauth2/token", server.uri())),
        );

        let token = credential
            .fetch_token_with_identity_header(&client, Some("env-secret"))
            .await
            .unwrap();

        assert_eq!(&token.token, "TOKEN");
    }

    #[tokio::test]
    async fn test_invalid_response_code() {
        let server = MockServer::start().await;
        let client = Client::new();

        Mock::given(method("POST"))
            .and(path("/oidc/v1/token"))
            .respond_with(ResponseTemplate::new(401).set_body_json(serde_json::json!({
                "error": "invalid_client",
                "error_id": "abc123",
                "error_description": "Client authentication failed"
            })))
            .mount(&server)
            .await;

        let credential = WorkspaceOAuthProvider::new("client_id", "client_secret", server.uri());

        let token = credential.fetch_token(&client).await;

        assert!(token.is_err());
    }

    #[tokio::test]
    async fn test_workload_identity() {
        let server = MockServer::start().await;
        let token_file = NamedTempFile::new().unwrap();
        let tenant = "tenant";
        std::fs::write(token_file.path(), "federated-token").unwrap();

        let client = Client::new();

        Mock::given(method("POST"))
            .and(path_regex(format!("/{tenant}/oauth2/v2.0/token")))
            .and(body_string_contains("federated-token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "TOKEN",
                "refresh_token": "",
                "expires_in": 3599,
                "expires_on": "1506484173",
                "not_before": "1506480273",
                "resource": "https://management.azure.com/",
                "token_type": "Bearer"
            })))
            .mount(&server)
            .await;

        let credential = WorkloadIdentityOAuthProvider::new(
            "client_id",
            token_file.path().to_str().unwrap(),
            tenant,
            Some(format!("{}/{tenant}/oauth2/v2.0/token", server.uri())),
        );

        let token = credential.fetch_token(&client).await.unwrap();

        assert_eq!(&token.token, "TOKEN");
    }

    #[test]
    fn test_oauth_client_cache_reuses_client_and_respects_bound() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let cache = Mutex::new(HashMap::new());
        let builds = AtomicUsize::new(0);
        let build = |ua: HeaderValue| {
            builds.fetch_add(1, Ordering::SeqCst);
            build_oauth_client(ua)
        };

        // Repeated calls with the default user agent build the client once.
        let _ = get_or_insert_oauth_client(&cache, None, build).unwrap();
        let _ = get_or_insert_oauth_client(&cache, None, build).unwrap();
        assert_eq!(builds.load(Ordering::SeqCst), 1);

        // A distinct user agent builds a separate client and reuses it on subsequent calls.
        let _ = get_or_insert_oauth_client(&cache, Some("CustomAgent/1.0"), build).unwrap();
        let _ = get_or_insert_oauth_client(&cache, Some("CustomAgent/1.0"), build).unwrap();
        assert_eq!(builds.load(Ordering::SeqCst), 2);

        // An invalid user agent fails before building a client.
        let err = get_or_insert_oauth_client(&cache, Some("bad\r\nagent"), build);
        assert!(matches!(err, Err(CatalogError::InvalidArgument(_))));
        assert_eq!(builds.load(Ordering::SeqCst), 2);

        // Cache size never exceeds MAX_CACHED_OAUTH_CLIENTS.
        for i in 0..(MAX_CACHED_OAUTH_CLIENTS + 4) {
            let ua = format!("Agent/{i}");
            let _ = get_or_insert_oauth_client(&cache, Some(&ua), build).unwrap();
        }
        assert_eq!(cache.lock().unwrap().len(), MAX_CACHED_OAUTH_CLIENTS);
    }

    #[tokio::test]
    async fn test_credential_provider_retrieve_caches_token_and_sends_user_agent() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oidc/v1/token"))
            .and(header("user-agent", "CustomAgent/2.0"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "cached-token",
                "token_type": "Bearer",
                "expires_in": 3600
            })))
            .expect(1)
            .mount(&server)
            .await;

        let provider = CredentialProvider::TokenCredential(
            TokenCache::default(),
            Some("CustomAgent/2.0".to_string()),
            Box::new(WorkspaceOAuthProvider::new(
                "client",
                "secret",
                server.uri(),
            )),
        );

        assert_eq!(
            provider.retrieve().await.unwrap(),
            Some("cached-token".to_string())
        );
        // Second call hits TokenCache without sending another HTTP request.
        assert_eq!(
            provider.retrieve().await.unwrap(),
            Some("cached-token".to_string())
        );
    }

    #[tokio::test]
    async fn test_credential_provider_retrieve_skips_client_build_on_cache_hit() {
        let cache = TokenCache::default();
        let _ = cache
            .get_or_insert_with(|| async {
                Ok::<_, CatalogError>(TemporaryToken {
                    token: "pre-cached".to_string(),
                    expiry: None,
                })
            })
            .await
            .unwrap();

        // Even with an unparseable user_agent, a TokenCache hit returns immediately without
        // parsing user_agent or building an OAuth reqwest::Client.
        let provider = CredentialProvider::TokenCredential(
            cache,
            Some("invalid\r\nheader".to_string()),
            Box::new(AzureCliCredential::new()),
        );
        assert_eq!(
            provider.retrieve().await.unwrap(),
            Some("pre-cached".to_string())
        );
    }

    #[tokio::test]
    async fn test_credential_provider_retrieve_refreshes_expired_token_with_default_user_agent() {
        let default_ua = crate::config::user_agent_header_or_default(None)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oidc/v1/token"))
            .and(header("user-agent", default_ua.as_str()))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "short-lived-token",
                "token_type": "Bearer",
                "expires_in": 60
            })))
            .expect(2)
            .mount(&server)
            .await;

        let provider = CredentialProvider::TokenCredential(
            TokenCache::default(),
            None,
            Box::new(WorkspaceOAuthProvider::new(
                "client",
                "secret",
                server.uri(),
            )),
        );

        // expires_in=60 is inside the 300s refresh margin, so both calls fetch from the server
        // while reusing the cached OAuth reqwest::Client.
        assert_eq!(
            provider.retrieve().await.unwrap(),
            Some("short-lived-token".to_string())
        );
        assert_eq!(
            provider.retrieve().await.unwrap(),
            Some("short-lived-token".to_string())
        );
    }

    #[tokio::test]
    async fn test_oauth_client_does_not_follow_redirects() {
        let origin = MockServer::start().await;
        let redirect_target = MockServer::start().await;

        Mock::given(method("POST"))
            .and(path("/oidc/v1/token"))
            .respond_with(
                ResponseTemplate::new(307)
                    .insert_header("location", format!("{}/steal", redirect_target.uri())),
            )
            .expect(1)
            .mount(&origin)
            .await;
        Mock::given(method("POST"))
            .and(path("/steal"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "stolen-token",
                "token_type": "Bearer",
                "expires_in": 3600
            })))
            .expect(0)
            .mount(&redirect_target)
            .await;

        let client = build_oauth_client(HeaderValue::from_static("SailTest/1.0")).unwrap();
        let provider = WorkspaceOAuthProvider::new("client", "super-secret", origin.uri());
        let result = provider.fetch_token(&client).await;
        assert!(result.is_err(), "{result:?}");
        assert!(
            redirect_target
                .received_requests()
                .await
                .unwrap()
                .is_empty()
        );
    }
}
