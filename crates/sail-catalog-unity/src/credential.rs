// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/d7dea29162451fd00b9579e3d7fb546d95fb5e4a/crates/catalog-unity/src/credential.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025

use std::fmt::{Debug, Formatter};
use std::process::Command;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use reqwest::header::{ACCEPT, HeaderValue, USER_AGENT};
use reqwest::{Client, Method, Response};
use sail_catalog::credentials::CatalogCredentials;
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::openapi::{
    PreparedErrorResponse, SensitiveSecret, extend_raw_secrets, extend_url_secrets,
    non_empty_json_str, prepare_error_response, read_error_body, sanitize_reqwest_error,
    sanitize_url, scrub_text_with_secrets, truncate_error_message,
};
use serde::Deserialize;
use serde::de::DeserializeOwned;

use crate::config::UNITY_USER_AGENT;
use crate::provider::{CONNECT_TIMEOUT, REQUEST_TIMEOUT};
use crate::token::{TemporaryToken, TokenCache};

// https://learn.microsoft.com/en-us/azure/databricks/dev-tools/api/latest/authentication

const DATABRICKS_RESOURCE_SCOPE: &str = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d";
const DATABRICKS_WORKSPACE_SCOPE: &str = "all-apis";
const CONTENT_TYPE_JSON: &str = "application/json";
const MSI_SECRET_ENV_KEY: &str = "IDENTITY_HEADER";
const MSI_API_VERSION: &str = "2019-08-01";
const TOKEN_PARSE_ERROR_MESSAGE: &str = "Failed to parse token response";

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
    async fn fetch_token(
        &self,
        client: &Client,
        user_agent: &HeaderValue,
    ) -> CatalogResult<TemporaryToken<String>>;
}

/// Provides credentials for use when signing requests
pub enum CredentialProvider {
    /// static bearer token
    BearerToken(String),

    /// a credential to fetch expiring auth tokens, and the pre-validated `User-Agent`
    /// header for token requests, or `None` for [`UNITY_USER_AGENT`]
    TokenCredential(
        TokenCache<String>,
        Option<HeaderValue>,
        Box<dyn TokenCredential>,
    ),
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

static OAUTH_CLIENT: LazyLock<Result<Client, String>> = LazyLock::new(|| {
    Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(REQUEST_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|e| format!("Failed to build OAuth client: {e}"))
});

fn oauth_client() -> CatalogResult<Client> {
    match OAUTH_CLIENT.as_ref() {
        Ok(client) => Ok(client.clone()),
        Err(message) => Err(CatalogError::External(message.clone())),
    }
}

#[async_trait::async_trait]
impl CatalogCredentials for CredentialProvider {
    async fn retrieve(&self) -> CatalogResult<Option<String>> {
        match self {
            CredentialProvider::BearerToken(token) => Ok(Some(token.clone())),
            CredentialProvider::TokenCredential(cache, user_agent, cred) => {
                let token = cache
                    .get_or_insert_with(|| async {
                        let client = oauth_client()?;
                        let user_agent = user_agent
                            .clone()
                            .unwrap_or_else(|| HeaderValue::from_static(UNITY_USER_AGENT));
                        cred.fetch_token(&client, &user_agent).await
                    })
                    .await?;
                Ok(Some(token))
            }
        }
    }

    async fn invalidate(&self, rejected: &str) {
        if let CredentialProvider::TokenCredential(cache, _, _) = self {
            cache.invalidate_if_eq(rejected).await;
        }
    }
}

#[derive(Deserialize, Debug)]
struct TokenResponse {
    access_token: String,
    expires_in: u64,
}

fn collect_oauth_secrets(endpoints: &[&str], raw_secrets: &[&str]) -> Vec<SensitiveSecret> {
    let mut secrets = Vec::new();
    for &endpoint in endpoints {
        extend_url_secrets(endpoint, &mut secrets);
    }
    extend_raw_secrets(raw_secrets, &mut secrets);
    secrets
}

fn replace_unsanitized_endpoints(text: &str, endpoints: &[&str]) -> String {
    let mut sanitized = text.to_string();
    for &endpoint in endpoints {
        let safe = sanitize_url(endpoint);
        if safe != endpoint {
            sanitized = sanitized.replace(endpoint, &safe);
        }
    }
    sanitized
}

fn scrub_oauth_text(text: &str, endpoints: &[&str], raw_secrets: &[&str]) -> String {
    let scrubbed = replace_unsanitized_endpoints(text, endpoints);
    let secrets = collect_oauth_secrets(endpoints, raw_secrets);
    let scrubbed = scrub_text_with_secrets(&scrubbed, &secrets);
    truncate_error_message(&scrubbed)
}

fn format_oauth_error_summary(
    prepared: &PreparedErrorResponse,
    endpoints: &[&str],
) -> Option<String> {
    let object = prepared
        .sanitized_json
        .as_ref()
        .and_then(serde_json::Value::as_object);

    let error_code = object
        .and_then(|obj| non_empty_json_str(obj.get("error")))
        .or(prepared.error_type.as_deref())
        .or_else(|| {
            object.and_then(|obj| {
                non_empty_json_str(obj.get("error").and_then(|error| error.get("code")))
                    .or_else(|| non_empty_json_str(obj.get("error_code")))
            })
        });
    let message = prepared.message.as_deref();

    let combined = match (error_code, message) {
        (Some(code), Some(msg)) if code != msg => format!("{code}: {msg}"),
        (Some(code), _) => code.to_string(),
        (None, Some(msg)) => msg.to_string(),
        (None, None) => return None,
    };

    let sanitized = replace_unsanitized_endpoints(&combined, endpoints);
    Some(truncate_error_message(&sanitized))
}

fn token_request_error(
    error: reqwest::Error,
    endpoint_url: &str,
    raw_secrets: &[&str],
) -> CatalogError {
    let error = sanitize_reqwest_error(error);
    let message = scrub_oauth_text(&error.to_string(), &[endpoint_url], raw_secrets);
    CatalogError::External(format!("Failed to fetch token: {message}"))
}

async fn non200_or_json<T: DeserializeOwned>(
    response: Response,
    endpoint_url: &str,
    raw_secrets: &[&str],
) -> CatalogResult<T> {
    let status = response.status();
    let response_url = response.url().as_str().to_string();
    let endpoints = [endpoint_url, response_url.as_str()];
    if !status.is_success() {
        let body = read_error_body(response).await;
        let secrets = collect_oauth_secrets(&endpoints, raw_secrets);
        let prepared = prepare_error_response(&body, false, &secrets);
        let detail = match format_oauth_error_summary(&prepared, &endpoints) {
            Some(summary) => format!("OAuth token request failed with status {status}: {summary}"),
            None => format!("OAuth token request failed with status {status}"),
        };
        return Err(match status {
            reqwest::StatusCode::UNAUTHORIZED => CatalogError::Unauthorized(detail),
            reqwest::StatusCode::FORBIDDEN => CatalogError::Forbidden(detail),
            status if status.is_client_error() => CatalogError::InvalidArgument(detail),
            _ => CatalogError::External(detail),
        });
    }
    let bytes = response.bytes().await.map_err(|e| {
        let e = sanitize_reqwest_error(e);
        let message = scrub_oauth_text(&e.to_string(), &endpoints, raw_secrets);
        CatalogError::External(format!("Failed to read token response: {message}"))
    })?;
    serde_json::from_slice(&bytes)
        .map_err(|_| CatalogError::External(TOKEN_PARSE_ERROR_MESSAGE.to_string()))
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
            .field("token_url", &sanitize_url(&self.token_url))
            .field("client_id", &self.client_id)
            .field("client_secret", &"[REDACTED]")
            .finish()
    }
}

impl WorkspaceOAuthProvider {
    /// Creates a provider for the workspace of the given URL.
    ///
    /// Strips any trailing `/api/2.1/unity-catalog` (or `/oidc/v1/token`) suffix while
    /// preserving any reverse-proxy subpath prefix on the workspace URL.
    pub fn new(
        client_id: impl Into<String>,
        client_secret: impl Into<String>,
        workspace_url: impl Into<String>,
    ) -> Self {
        const OIDC_TOKEN_PATH: &str = "/oidc/v1/token";
        let workspace_url = workspace_url.into();
        let trimmed = workspace_url.trim().trim_end_matches('/');
        let workspace_base = match reqwest::Url::parse(trimmed) {
            Ok(url) if url.has_host() => {
                let path = url.path().trim_end_matches('/');
                let prefix = path
                    .strip_suffix(crate::provider::WORKSPACE_API_PATH)
                    .or_else(|| path.strip_suffix(OIDC_TOKEN_PATH))
                    .unwrap_or(path);
                format!("{}{prefix}", url.origin().ascii_serialization())
            }
            _ => trimmed
                .strip_suffix(crate::provider::WORKSPACE_API_PATH)
                .or_else(|| trimmed.strip_suffix(OIDC_TOKEN_PATH))
                .unwrap_or(trimmed)
                .to_string(),
        };
        Self {
            token_url: format!("{workspace_base}{OIDC_TOKEN_PATH}"),
            client_id: client_id.into(),
            client_secret: client_secret.into(),
        }
    }
}

#[async_trait::async_trait]
impl TokenCredential for WorkspaceOAuthProvider {
    async fn fetch_token(
        &self,
        client: &Client,
        user_agent: &HeaderValue,
    ) -> CatalogResult<TemporaryToken<String>> {
        let secrets = [self.client_secret.as_str()];
        let response = client
            .request(Method::POST, &self.token_url)
            .header(ACCEPT, HeaderValue::from_static(CONTENT_TYPE_JSON))
            .header(USER_AGENT, user_agent.clone())
            .form(&[
                ("client_id", self.client_id.as_str()),
                ("client_secret", self.client_secret.as_str()),
                ("scope", DATABRICKS_WORKSPACE_SCOPE),
                ("grant_type", "client_credentials"),
            ])
            .send()
            .await
            .map_err(|e| token_request_error(e, &self.token_url, &secrets))?;

        let response: TokenResponse = non200_or_json(response, &self.token_url, &secrets).await?;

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
            .field("token_url", &sanitize_url(&self.token_url))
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
        let authority_host = authority_host.trim().trim_end_matches('/');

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
    async fn fetch_token(
        &self,
        client: &Client,
        user_agent: &HeaderValue,
    ) -> CatalogResult<TemporaryToken<String>> {
        let secrets = [self.client_secret.as_str()];
        let response = client
            .request(Method::POST, &self.token_url)
            .header(ACCEPT, HeaderValue::from_static(CONTENT_TYPE_JSON))
            .header(USER_AGENT, user_agent.clone())
            .form(&[
                ("client_id", self.client_id.as_str()),
                ("client_secret", self.client_secret.as_str()),
                ("scope", &format!("{DATABRICKS_RESOURCE_SCOPE}/.default")),
                ("grant_type", "client_credentials"),
            ])
            .send()
            .await
            .map_err(|e| token_request_error(e, &self.token_url, &secrets))?;

        let response: TokenResponse = non200_or_json(response, &self.token_url, &secrets).await?;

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
    async fn fetch_token(
        &self,
        _client: &Client,
        _user_agent: &HeaderValue,
    ) -> CatalogResult<TemporaryToken<String>> {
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
                let token_response = serde_json::from_slice::<AzureCliTokenResponse>(
                    &az_output.stdout,
                )
                .map_err(|_| CatalogError::External(TOKEN_PARSE_ERROR_MESSAGE.to_string()))?;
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
                let message =
                    scrub_oauth_text(String::from_utf8_lossy(&az_output.stderr).trim(), &[], &[]);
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
pub struct WorkloadIdentityOAuthProvider {
    token_url: String,
    client_id: String,
    federated_token_file: String,
}

impl Debug for WorkloadIdentityOAuthProvider {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkloadIdentityOAuthProvider")
            .field("token_url", &sanitize_url(&self.token_url))
            .field("client_id", &self.client_id)
            .field("federated_token_file", &self.federated_token_file)
            .finish()
    }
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
        let authority_host = authority_host.trim().trim_end_matches('/');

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
    async fn fetch_token(
        &self,
        client: &Client,
        user_agent: &HeaderValue,
    ) -> CatalogResult<TemporaryToken<String>> {
        let token_str = std::fs::read_to_string(&self.federated_token_file).map_err(|e| {
            CatalogError::InvalidArgument(format!(
                "failed reading federated token file {}: {e}",
                self.federated_token_file
            ))
        })?;
        let secrets = [token_str.as_str()];

        // https://learn.microsoft.com/en-us/azure/active-directory/develop/v2-oauth2-client-creds-grant-flow#third-case-access-token-request-with-a-federated-credential
        let response = client
            .request(Method::POST, &self.token_url)
            .header(ACCEPT, HeaderValue::from_static(CONTENT_TYPE_JSON))
            .header(USER_AGENT, user_agent.clone())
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
            .map_err(|e| token_request_error(e, &self.token_url, &secrets))?;

        let response: TokenResponse = non200_or_json(response, &self.token_url, &secrets).await?;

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
pub struct ImdsManagedIdentityOAuthProvider {
    msi_endpoint: String,
    client_id: Option<String>,
    object_id: Option<String>,
    msi_res_id: Option<String>,
}

impl Debug for ImdsManagedIdentityOAuthProvider {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ImdsManagedIdentityOAuthProvider")
            .field("msi_endpoint", &sanitize_url(&self.msi_endpoint))
            .field("client_id", &self.client_id)
            .field("object_id", &self.object_id)
            .field("msi_res_id", &self.msi_res_id)
            .finish()
    }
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
        user_agent: &HeaderValue,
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
            .header(USER_AGENT, user_agent.clone())
            .query(&query_items);

        if let Some(value) = identity_header {
            let mut header_value = HeaderValue::from_str(value).map_err(|_| {
                CatalogError::InvalidArgument(
                    "Invalid IDENTITY_HEADER environment variable value".to_string(),
                )
            })?;
            header_value.set_sensitive(true);
            builder = builder.header("x-identity-header", header_value);
        }

        let raw_secrets: &[&str] = match &identity_header {
            Some(value) => std::slice::from_ref(value),
            None => &[],
        };

        let response = builder
            .send()
            .await
            .map_err(|e| token_request_error(e, &self.msi_endpoint, raw_secrets))?;

        let response: MsiTokenResponse =
            non200_or_json(response, &self.msi_endpoint, raw_secrets).await?;

        Ok(TemporaryToken {
            token: response.access_token,
            expiry: Some(Instant::now() + Duration::from_secs(response.expires_in)),
        })
    }
}

#[async_trait::async_trait]
impl TokenCredential for ImdsManagedIdentityOAuthProvider {
    /// Fetch a token
    async fn fetch_token(
        &self,
        client: &Client,
        user_agent: &HeaderValue,
    ) -> Result<TemporaryToken<String>, CatalogError> {
        let identity_header = std::env::var(MSI_SECRET_ENV_KEY).ok();
        self.fetch_token_with_identity_header(client, user_agent, identity_header.as_deref())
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

    fn default_ua() -> HeaderValue {
        HeaderValue::from_static(UNITY_USER_AGENT)
    }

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
            .fetch_token_with_identity_header(&client, &default_ua(), Some("env-secret"))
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

        let token = credential.fetch_token(&client, &default_ua()).await;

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

        let token = credential
            .fetch_token(&client, &default_ua())
            .await
            .unwrap();

        assert_eq!(&token.token, "TOKEN");
    }

    #[tokio::test]
    async fn test_shared_oauth_client_attaches_per_request_user_agent() {
        let server = MockServer::start().await;

        Mock::given(method("POST"))
            .and(path("/oidc/v1/token"))
            .and(header("user-agent", "CustomAgent/1.0"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "TOKEN-CUSTOM",
                "expires_in": 3599
            })))
            .mount(&server)
            .await;

        let provider = CredentialProvider::TokenCredential(
            TokenCache::default(),
            Some(HeaderValue::from_static("CustomAgent/1.0")),
            Box::new(WorkspaceOAuthProvider::new(
                "client_id",
                "client_secret",
                server.uri(),
            )),
        );

        assert_eq!(
            provider.retrieve().await.unwrap(),
            Some("TOKEN-CUSTOM".to_string())
        );
    }

    #[tokio::test]
    async fn test_credential_provider_retrieve_skips_fetch_on_cache_hit() {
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

        let provider = CredentialProvider::TokenCredential(
            cache,
            Some(HeaderValue::from_static("CustomAgent/1.0")),
            Box::new(AzureCliCredential::new()),
        );
        assert_eq!(
            provider.retrieve().await.unwrap(),
            Some("pre-cached".to_string())
        );
    }
}
