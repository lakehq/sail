// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/16621c499106dbaac11560441e0c59ed9346b4b9/crates/catalog-unity/src/lib.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025

use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::fmt::{Debug, Formatter};
use std::str::FromStr;

use reqwest::header::HeaderValue;
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::openapi::{REDACTED, sanitize_url};
use sail_common::config::UnityCatalogAuth;
use secrecy::{ExposeSecret, SecretString};

use crate::credential::{
    AzureCliCredential, ClientSecretOAuthProvider, CredentialProvider,
    ImdsManagedIdentityOAuthProvider, WorkloadIdentityOAuthProvider, WorkspaceOAuthProvider,
};
use crate::provider::{DEFAULT_URI, WORKSPACE_API_PATH};
use crate::token::TokenCache;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum UnityCatalogConfigKey {
    /// Url of a Databricks workspace
    ///
    /// Supported keys:
    /// - `unity_workspace_url`
    /// - `databricks_workspace_url`
    /// - `workspace_url`
    ///
    /// Deprecated: Please use the DATABRICKS_HOST env variable
    WorkspaceUrl,

    /// Host of the Databricks workspace
    Host,

    /// Access token to authorize API requests
    ///
    /// Supported keys:
    /// - `unity_access_token`
    /// - `databricks_access_token`
    /// - `access_token`
    ///
    /// Deprecated: Please use the DATABRICKS_TOKEN env variable
    AccessToken,

    /// Token to use for Databricks Unity
    Token,

    /// Service principal client id for authorizing requests
    ///
    /// Supported keys:
    /// - `azure_client_id`
    /// - `unity_client_id`
    /// - `client_id`
    ClientId,

    /// Service principal client secret for authorizing requests
    ///
    /// Supported keys:
    /// - `azure_client_secret`
    /// - `unity_client_secret`
    /// - `client_secret`
    ClientSecret,

    /// Authority (tenant) id used in oauth flows
    ///
    /// Supported keys:
    /// - `azure_tenant_id`
    /// - `unity_tenant_id`
    /// - `tenant_id`
    AuthorityId,

    /// Authority host used in oauth flows
    ///
    /// Supported keys:
    /// - `azure_authority_host`
    /// - `unity_authority_host`
    /// - `authority_host`
    AuthorityHost,

    /// Endpoint to request a imds managed identity token
    ///
    /// Supported keys:
    /// - `azure_msi_endpoint`
    /// - `azure_identity_endpoint`
    /// - `identity_endpoint`
    /// - `msi_endpoint`
    MsiEndpoint,

    /// Msi resource id for use with managed identity authentication
    ///
    /// Supported keys:
    /// - `azure_msi_resource_id`
    /// - `msi_resource_id`
    MsiResourceId,

    /// Object id for use with managed identity authentication
    ///
    /// Supported keys:
    /// - `azure_object_id`
    /// - `object_id`
    ObjectId,

    /// File containing token for Azure AD workload identity federation
    ///
    /// Supported keys:
    /// - `azure_federated_token_file`
    /// - `federated_token_file`
    FederatedTokenFile,

    /// Use azure cli for acquiring access token
    ///
    /// Supported keys:
    /// - `azure_use_azure_cli`
    /// - `use_azure_cli`
    UseAzureCli,

    /// Allow http url (e.g. http://localhost:8080/api/2.1/...)
    /// Supported keys:
    /// - `unity_allow_http_url`
    AllowHttpUrl,

    /// The value of the `User-Agent` header of the requests to the catalog
    /// and of the requests for an access token
    ///
    /// Supported keys:
    /// - `unity_user_agent`
    /// - `user_agent`
    UserAgent,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum ConfigSlot {
    Uri,
    BearerToken,
    ClientId,
    ClientSecret,
    AuthorityId,
    AuthorityHost,
    MsiEndpoint,
    MsiResourceId,
    ObjectId,
    FederatedTokenFile,
    UseAzureCli,
    AllowHttpUrl,
    UserAgent,
}

impl ConfigSlot {
    fn is_auth(self) -> bool {
        !matches!(self, Self::Uri | Self::AllowHttpUrl | Self::UserAgent)
    }
}

impl UnityCatalogConfigKey {
    fn slot(self) -> ConfigSlot {
        match self {
            Self::Host | Self::WorkspaceUrl => ConfigSlot::Uri,
            Self::AccessToken | Self::Token => ConfigSlot::BearerToken,
            Self::ClientId => ConfigSlot::ClientId,
            Self::ClientSecret => ConfigSlot::ClientSecret,
            Self::AuthorityId => ConfigSlot::AuthorityId,
            Self::AuthorityHost => ConfigSlot::AuthorityHost,
            Self::MsiEndpoint => ConfigSlot::MsiEndpoint,
            Self::MsiResourceId => ConfigSlot::MsiResourceId,
            Self::ObjectId => ConfigSlot::ObjectId,
            Self::FederatedTokenFile => ConfigSlot::FederatedTokenFile,
            Self::UseAzureCli => ConfigSlot::UseAzureCli,
            Self::AllowHttpUrl => ConfigSlot::AllowHttpUrl,
            Self::UserAgent => ConfigSlot::UserAgent,
        }
    }
}

/// Returns a deterministic precedence rank for a lowercased key name (higher wins):
/// unprefixed explicit option > `unity_*` > `uc_*` > `databricks_*`, with non-deprecated
/// `*_host` / `*_token` preferred over deprecated `*_workspace_url` / `*_access_token`.
fn key_precedence(lower: &str) -> (u8, u8) {
    let prefix_rank = if lower.starts_with("databricks_") {
        0
    } else if lower.starts_with("uc_") {
        1
    } else if lower.starts_with("unity_") {
        2
    } else {
        3
    };
    let non_deprecated_rank =
        u8::from(!(lower.ends_with("workspace_url") || lower.ends_with("access_token")));
    (prefix_rank, non_deprecated_rank)
}

impl FromStr for UnityCatalogConfigKey {
    type Err = CatalogError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "access_token"
            | "unity_access_token"
            | "uc_access_token"
            | "databricks_access_token"
            | "databricks_token" => Ok(UnityCatalogConfigKey::AccessToken),
            "authority_host"
            | "unity_authority_host"
            | "uc_authority_host"
            | "databricks_authority_host" => Ok(UnityCatalogConfigKey::AuthorityHost),
            "authority_id"
            | "unity_authority_id"
            | "uc_authority_id"
            | "databricks_authority_id" => Ok(UnityCatalogConfigKey::AuthorityId),
            "client_id" | "unity_client_id" | "uc_client_id" | "databricks_client_id" => {
                Ok(UnityCatalogConfigKey::ClientId)
            }
            "client_secret"
            | "unity_client_secret"
            | "uc_client_secret"
            | "databricks_client_secret" => Ok(UnityCatalogConfigKey::ClientSecret),
            "federated_token_file"
            | "unity_federated_token_file"
            | "uc_federated_token_file"
            | "databricks_federated_token_file" => Ok(UnityCatalogConfigKey::FederatedTokenFile),
            "host" => Ok(UnityCatalogConfigKey::Host),
            "msi_endpoint"
            | "unity_msi_endpoint"
            | "uc_msi_endpoint"
            | "databricks_msi_endpoint" => Ok(UnityCatalogConfigKey::MsiEndpoint),
            "msi_resource_id"
            | "unity_msi_resource_id"
            | "uc_msi_resource_id"
            | "databricks_msi_resource_id" => Ok(UnityCatalogConfigKey::MsiResourceId),
            "object_id" | "unity_object_id" | "uc_object_id" | "databricks_object_id" => {
                Ok(UnityCatalogConfigKey::ObjectId)
            }
            "token" => Ok(UnityCatalogConfigKey::Token),
            "use_azure_cli"
            | "unity_use_azure_cli"
            | "uc_use_azure_cli"
            | "databricks_use_azure_cli" => Ok(UnityCatalogConfigKey::UseAzureCli),
            "workspace_url"
            | "unity_workspace_url"
            | "uc_workspace_url"
            | "databricks_workspace_url"
            | "databricks_host"
            | "unity_host"
            | "uc_host" => Ok(UnityCatalogConfigKey::WorkspaceUrl),
            "allow_http_url"
            | "unity_allow_http_url"
            | "uc_allow_http_url"
            | "databricks_allow_http_url" => Ok(UnityCatalogConfigKey::AllowHttpUrl),
            "user_agent" | "unity_user_agent" | "uc_user_agent" | "databricks_user_agent" => {
                Ok(UnityCatalogConfigKey::UserAgent)
            }
            _ => Err(CatalogError::InvalidArgument(format!(
                "Unknown UnityCatalogConfigKey: {s}",
            ))),
        }
    }
}

impl AsRef<str> for UnityCatalogConfigKey {
    fn as_ref(&self) -> &str {
        match self {
            UnityCatalogConfigKey::AccessToken => "unity_access_token",
            UnityCatalogConfigKey::AllowHttpUrl => "unity_allow_http_url",
            UnityCatalogConfigKey::AuthorityHost => "unity_authority_host",
            UnityCatalogConfigKey::AuthorityId => "unity_authority_id",
            UnityCatalogConfigKey::ClientId => "unity_client_id",
            UnityCatalogConfigKey::ClientSecret => "unity_client_secret",
            UnityCatalogConfigKey::FederatedTokenFile => "unity_federated_token_file",
            UnityCatalogConfigKey::Host => "databricks_host",
            UnityCatalogConfigKey::MsiEndpoint => "unity_msi_endpoint",
            UnityCatalogConfigKey::MsiResourceId => "unity_msi_resource_id",
            UnityCatalogConfigKey::ObjectId => "unity_object_id",
            UnityCatalogConfigKey::UseAzureCli => "unity_use_azure_cli",
            UnityCatalogConfigKey::UserAgent => "unity_user_agent",
            UnityCatalogConfigKey::Token => "databricks_token",
            UnityCatalogConfigKey::WorkspaceUrl => "unity_workspace_url",
        }
    }
}

pub struct UnityCatalogConfig {
    pub uri: String,
    pub bearer_token: Option<SecretString>,
    pub client_id: Option<String>,
    pub client_secret: Option<SecretString>,
    pub authority_id: Option<String>,
    pub authority_host: Option<String>,
    pub msi_endpoint: Option<String>,
    pub msi_resource_id: Option<String>,
    pub object_id: Option<String>,
    pub federated_token_file: Option<String>,
    pub use_azure_cli: bool,
    pub allow_http_url: bool,
    /// The value of the `User-Agent` header, or `None` for [`UNITY_USER_AGENT`].
    pub user_agent: Option<String>,
}

impl Debug for UnityCatalogConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnityCatalogConfig")
            .field("uri", &sanitize_url(&self.uri))
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| REDACTED),
            )
            .field("client_id", &self.client_id)
            .field(
                "client_secret",
                &self.client_secret.as_ref().map(|_| REDACTED),
            )
            .field("authority_id", &self.authority_id)
            .field(
                "authority_host",
                &self.authority_host.as_deref().map(sanitize_url),
            )
            .field(
                "msi_endpoint",
                &self.msi_endpoint.as_deref().map(sanitize_url),
            )
            .field("msi_resource_id", &self.msi_resource_id)
            .field("object_id", &self.object_id)
            .field("federated_token_file", &self.federated_token_file)
            .field("use_azure_cli", &self.use_azure_cli)
            .field("allow_http_url", &self.allow_http_url)
            .field("user_agent", &self.user_agent)
            .finish()
    }
}

/// The value of the `User-Agent` header of the requests to Unity Catalog when the
/// `user_agent` option is not set, such as `Sail/0.7.3 Delta Spark`.
///
/// Databricks accepts the requests of the Unity Catalog Delta API that write (the storage
/// credentials for writing, staging tables, creating a table, and commits) only from
/// clients that it recognizes by the products in the `User-Agent` header, and answers the
/// others with HTTP 400. The `Delta` and `Spark` products say that Sail implements the
/// Delta protocol and the Spark API. They have no version, since Sail does not follow the
/// version of one release of Delta Lake or of Spark.
/// Remove the two products when Databricks recognizes Sail by its own name.
pub(crate) const UNITY_USER_AGENT: &str =
    concat!("Sail/", env!("CARGO_PKG_VERSION"), " Delta Spark");

/// Returns the message of the error for an HTTP 400 response of Unity Catalog. When the
/// structured error type is a bad-request / invalid-parameter error and the response says
/// that the server refuses the `User-Agent` header of the request, the message starts with
/// what to do about it, and the answer of the server follows.
///
/// The Delta REST API of Unity Catalog on Databricks answers such a request with "The UC
/// Delta API requires clients to identify the calling application in the User-Agent
/// header. The provided User-Agent '...' is insufficient. ...". Each of the two sentences
/// is recognized on its own, so the hint stays if the wording of one of them changes.
pub(crate) fn bad_request_message(error_type: Option<&str>, message: String) -> String {
    let eligible_error_type = error_type.is_some_and(|error_type| {
        error_type.eq_ignore_ascii_case("BadRequestException")
            || error_type.eq_ignore_ascii_case("InvalidParameterValueException")
            || error_type.eq_ignore_ascii_case("INVALID_PARAMETER_VALUE")
            || error_type.eq_ignore_ascii_case("BAD_REQUEST")
    });
    if !eligible_error_type {
        return message;
    }
    let lower = message.to_ascii_lowercase();
    let refused = lower.contains("user-agent")
        && (lower.contains("identify the calling application")
            || lower.contains("is insufficient"));
    if !refused {
        return message;
    }
    format!(
        "Unity Catalog rejected the `User-Agent` header that Sail sent. Set the `user_agent` \
         option of the catalog to a value that the server accepts. {message}"
    )
}

/// Returns the `User-Agent` header of the requests to Unity Catalog, which is the
/// configured value, or [`UNITY_USER_AGENT`] without one.
pub(crate) fn user_agent_header_or_default(value: Option<&str>) -> CatalogResult<HeaderValue> {
    match value {
        Some(value) => user_agent_header(value),
        None => Ok(HeaderValue::from_static(UNITY_USER_AGENT)),
    }
}

/// Returns the `User-Agent` header for a configured value.
///
/// The value is a list of products as in RFC 9110, such as `MyEngine/1.2 MyConnector/0.4`.
/// It is sent as it is, so only an empty value and a value that cannot be a header value
/// are refused.
fn user_agent_header(value: &str) -> CatalogResult<HeaderValue> {
    if value.trim().is_empty() {
        return Err(CatalogError::InvalidArgument(
            "The Unity Catalog option `user_agent` must not be empty".to_string(),
        ));
    }
    HeaderValue::from_str(value).map_err(|e| {
        CatalogError::InvalidArgument(format!(
            "The Unity Catalog option `user_agent` is not a valid header value: {e}"
        ))
    })
}

fn str_is_truthy(value: &str) -> bool {
    let value = value.trim();
    value.eq_ignore_ascii_case("1")
        | value.eq_ignore_ascii_case("true")
        | value.eq_ignore_ascii_case("on")
        | value.eq_ignore_ascii_case("yes")
        | value.eq_ignore_ascii_case("y")
}

/// Returns the URI of the Unity Catalog API for a workspace URL.
///
/// The API path is added if the URL has no path, since the host of a workspace
/// (e.g. `DATABRICKS_HOST`) is configured without it.
fn workspace_api_uri(workspace_url: &str) -> String {
    match reqwest::Url::parse(workspace_url) {
        Ok(url) if url.has_host() && matches!(url.path(), "" | "/") => {
            format!("{}{WORKSPACE_API_PATH}", url.origin().ascii_serialization())
        }
        _ => workspace_url.to_string(),
    }
}

impl UnityCatalogConfig {
    pub fn from_catalog(
        uri: Option<String>,
        auth: &UnityCatalogAuth,
        user_agent: Option<String>,
    ) -> CatalogResult<Self> {
        let mut options = HashMap::new();
        if let Some(value) = user_agent {
            options.insert("user_agent".to_string(), value);
        }
        for (key, value) in [
            ("client_id", &auth.client_id),
            ("authority_id", &auth.authority_id),
            ("authority_host", &auth.authority_host),
            ("federated_token_file", &auth.federated_token_file),
            ("msi_endpoint", &auth.msi_endpoint),
            ("msi_resource_id", &auth.msi_resource_id),
            ("object_id", &auth.object_id),
        ] {
            if let Some(value) = value {
                options.insert(key.to_string(), value.clone());
            }
        }
        if let Some(secret) = &auth.client_secret {
            options.insert(
                "client_secret".to_string(),
                secret.expose_secret().to_string(),
            );
        }
        if let Some(value) = auth.use_azure_cli {
            options.insert("use_azure_cli".to_string(), value.to_string());
        }
        Self::new(uri, &auth.token, Some(options))
    }

    pub fn new(
        uri: Option<String>,
        token: &Option<SecretString>,
        options: Option<HashMap<String, String>>,
    ) -> CatalogResult<Self> {
        Self::new_with_env(uri, token, options, std::env::vars_os())
    }

    fn new_with_env(
        uri: Option<String>,
        token: &Option<SecretString>,
        options: Option<HashMap<String, String>>,
        env: impl IntoIterator<Item = (OsString, OsString)>,
    ) -> CatalogResult<Self> {
        let mut config = Self {
            uri: DEFAULT_URI.to_string(),
            bearer_token: None,
            client_id: None,
            client_secret: None,
            authority_id: None,
            authority_host: None,
            msi_endpoint: None,
            msi_resource_id: None,
            object_id: None,
            federated_token_file: None,
            use_azure_cli: false,
            allow_http_url: false,
            user_agent: None,
        };

        let mut explicit_slots = HashSet::new();
        if uri.is_some() {
            explicit_slots.insert(ConfigSlot::Uri);
        }
        if token.is_some() {
            explicit_slots.insert(ConfigSlot::BearerToken);
        }

        let resolved_options = if let Some(opts) = options {
            let resolved = resolve_option_entries(opts)?;
            explicit_slots.extend(resolved.keys().copied());
            resolved
        } else {
            HashMap::new()
        };

        // Precedence (lowest to highest): defaults < env (UNITY_* > UC_* > DATABRICKS_*)
        // < explicit uri/token arguments < explicit options map.
        config.apply_env(env, &explicit_slots)?;

        if let Some(uri) = uri {
            config.uri = uri;
        }
        if let Some(token) = token {
            config.set_option(
                UnityCatalogConfigKey::Token,
                token.expose_secret().to_string(),
            )?;
        }
        for (config_key, value) in resolved_options.into_values() {
            config.set_option(config_key, value)?;
        }

        Ok(config)
    }

    fn apply_env(
        &mut self,
        env: impl IntoIterator<Item = (OsString, OsString)>,
        explicit_slots: &HashSet<ConfigSlot>,
    ) -> CatalogResult<()> {
        // An explicit identity must not pick up another catalog's token, secret or tenant.
        let explicit_auth = explicit_slots.iter().any(|slot| slot.is_auth());
        let mut selected: HashMap<ConfigSlot, ((u8, u8), String, UnityCatalogConfigKey, String)> =
            HashMap::new();
        for (os_key, os_value) in env {
            let (Some(key), Some(value)) = (os_key.to_str(), os_value.to_str()) else {
                continue;
            };
            let lower = key.trim().to_ascii_lowercase();
            if !(lower.starts_with("unity_")
                || lower.starts_with("uc_")
                || lower.starts_with("databricks_"))
            {
                continue;
            }
            let Ok(config_key) = UnityCatalogConfigKey::from_str(&lower) else {
                continue;
            };
            let slot = config_key.slot();
            if explicit_slots.contains(&slot) || (explicit_auth && slot.is_auth()) {
                continue;
            }
            let rank = key_precedence(&lower);
            let replace = match selected.get(&slot) {
                None => true,
                Some((existing_rank, existing_key, _, _)) => {
                    rank > *existing_rank || (rank == *existing_rank && lower > *existing_key)
                }
            };
            if replace {
                selected.insert(slot, (rank, lower, config_key, value.to_string()));
            }
        }
        for (_, _, config_key, value) in selected.into_values() {
            self.set_option(config_key, value)?;
        }
        Ok(())
    }

    pub fn apply_options(&mut self, options: HashMap<String, String>) -> CatalogResult<()> {
        for (config_key, value) in resolve_option_entries(options)?.into_values() {
            self.set_option(config_key, value)?;
        }
        Ok(())
    }

    pub fn set_option(&mut self, key: UnityCatalogConfigKey, value: String) -> CatalogResult<()> {
        match key {
            UnityCatalogConfigKey::AccessToken | UnityCatalogConfigKey::Token => {
                self.bearer_token = Some(SecretString::new(value.into_boxed_str()));
            }
            UnityCatalogConfigKey::AllowHttpUrl => {
                self.allow_http_url = str_is_truthy(&value);
            }
            UnityCatalogConfigKey::ClientId => {
                self.client_id = Some(value);
            }
            UnityCatalogConfigKey::ClientSecret => {
                self.client_secret = Some(SecretString::new(value.into_boxed_str()));
            }
            UnityCatalogConfigKey::AuthorityId => {
                self.authority_id = Some(value);
            }
            UnityCatalogConfigKey::AuthorityHost => {
                self.authority_host = Some(value);
            }
            UnityCatalogConfigKey::Host | UnityCatalogConfigKey::WorkspaceUrl => {
                self.uri = workspace_api_uri(&value);
            }
            UnityCatalogConfigKey::MsiEndpoint => {
                self.msi_endpoint = Some(value);
            }
            UnityCatalogConfigKey::MsiResourceId => {
                self.msi_resource_id = Some(value);
            }
            UnityCatalogConfigKey::ObjectId => {
                self.object_id = Some(value);
            }
            UnityCatalogConfigKey::FederatedTokenFile => {
                self.federated_token_file = Some(value);
            }
            UnityCatalogConfigKey::UseAzureCli => {
                self.use_azure_cli = str_is_truthy(&value);
            }
            UnityCatalogConfigKey::UserAgent => {
                user_agent_header(&value)?;
                self.user_agent = Some(value);
            }
        }
        Ok(())
    }

    pub fn get_credential_provider(&self) -> Option<CredentialProvider> {
        if let Some(token) = &self.bearer_token {
            return Some(CredentialProvider::BearerToken(
                token.expose_secret().to_string(),
            ));
        }

        let user_agent = self
            .user_agent
            .as_deref()
            .and_then(|value| user_agent_header(value).ok());

        if let (Some(client_id), Some(client_secret), Some(authority_id)) =
            (&self.client_id, &self.client_secret, &self.authority_id)
        {
            return Some(CredentialProvider::TokenCredential(
                TokenCache::default(),
                user_agent,
                Box::new(ClientSecretOAuthProvider::new(
                    client_id,
                    client_secret.expose_secret(),
                    authority_id,
                    self.authority_host.as_ref(),
                )),
            ));
        }

        if let (Some(client_id), Some(client_secret)) = (&self.client_id, &self.client_secret) {
            return Some(CredentialProvider::TokenCredential(
                TokenCache::default(),
                user_agent,
                Box::new(WorkspaceOAuthProvider::new(
                    client_id,
                    client_secret.expose_secret(),
                    &self.uri,
                )),
            ));
        }

        if let (Some(client_id), Some(federated_token_file), Some(authority_id)) = (
            &self.client_id,
            &self.federated_token_file,
            &self.authority_id,
        ) {
            return Some(CredentialProvider::TokenCredential(
                TokenCache::default(),
                user_agent,
                Box::new(WorkloadIdentityOAuthProvider::new(
                    client_id,
                    federated_token_file,
                    authority_id,
                    self.authority_host.clone(),
                )),
            ));
        }

        if self.use_azure_cli {
            return Some(CredentialProvider::TokenCredential(
                TokenCache::default(),
                user_agent,
                Box::new(AzureCliCredential::new()),
            ));
        }

        if self.msi_endpoint.is_some() || self.msi_resource_id.is_some() {
            return Some(CredentialProvider::TokenCredential(
                TokenCache::default(),
                user_agent,
                Box::new(ImdsManagedIdentityOAuthProvider::new(
                    self.client_id.clone(),
                    self.object_id.clone(),
                    self.msi_resource_id.clone(),
                    self.msi_endpoint.clone(),
                )),
            ));
        }

        None
    }
}

fn resolve_option_entries(
    options: HashMap<String, String>,
) -> CatalogResult<HashMap<ConfigSlot, (UnityCatalogConfigKey, String)>> {
    let mut selected: HashMap<ConfigSlot, ((u8, u8), String, UnityCatalogConfigKey, String)> =
        HashMap::new();
    for (key, value) in options {
        let config_key = UnityCatalogConfigKey::from_str(&key)?;
        let slot = config_key.slot();
        let rank = key_precedence(&key);
        let replace = match selected.get(&slot) {
            None => true,
            Some((existing_rank, existing_key, _, _)) => {
                rank > *existing_rank || (rank == *existing_rank && key > *existing_key)
            }
        };
        if replace {
            selected.insert(slot, (rank, key, config_key, value));
        }
    }
    Ok(selected
        .into_iter()
        .map(|(slot, (_, _, config_key, value))| (slot, (config_key, value)))
        .collect())
}

#[cfg(test)]
mod tests {
    use sail_common::config::CatalogType;

    use super::*;

    #[test]
    fn explicit_catalog_identity_excludes_environment_credentials() -> CatalogResult<()> {
        let env = [
            ("DATABRICKS_TOKEN".into(), "other-token".into()),
            ("UC_AUTHORITY_ID".into(), "other-tenant".into()),
            ("UNITY_CLIENT_SECRET".into(), "other-secret".into()),
            ("UNITY_HOST".into(), "https://workspace.example".into()),
        ];
        let config = UnityCatalogConfig::new_with_env(
            None,
            &None,
            Some(HashMap::from([
                ("client_id".into(), "app".into()),
                ("client_secret".into(), "catalog-secret".into()),
            ])),
            env.clone(),
        )?;
        assert!(config.bearer_token.is_none());
        assert!(config.authority_id.is_none());
        assert_eq!(
            config.client_secret.as_ref().map(|s| s.expose_secret()),
            Some("catalog-secret")
        );
        assert_eq!(
            config.uri,
            "https://workspace.example/api/2.1/unity-catalog"
        );
        let inherited = UnityCatalogConfig::new_with_env(None, &None, None, env)?;
        assert_eq!(
            inherited.bearer_token.as_ref().map(|s| s.expose_secret()),
            Some("other-token")
        );
        Ok(())
    }

    #[test]
    fn catalog_authentication_methods() -> Result<(), Box<dyn std::error::Error>> {
        for fields in [
            serde_json::json!({"client_id":"app", "client_secret":"private-value"}),
            serde_json::json!({"client_id":"app", "client_secret":"private-value", "authority_id":"tenant"}),
            serde_json::json!({"client_id":"app", "authority_id":"tenant", "federated_token_file":"token-file"}),
            serde_json::json!({"msi_endpoint":"http://localhost", "msi_resource_id":"resource", "object_id":"object"}),
            serde_json::json!({"use_azure_cli":true}),
        ] {
            let mut entry = fields;
            entry["type"] = "unity".into();
            entry["name"] = "catalog".into();
            let CatalogType::Unity { auth, .. } = serde_json::from_value(entry)? else {
                unreachable!()
            };
            let config = UnityCatalogConfig::from_catalog(None, &auth, None)?;
            assert_eq!(config.client_id, auth.client_id);
            assert_eq!(config.authority_id, auth.authority_id);
            assert_eq!(config.federated_token_file, auth.federated_token_file);
            assert_eq!(config.object_id, auth.object_id);
            assert_eq!(config.msi_resource_id, auth.msi_resource_id);
            assert_eq!(config.msi_endpoint, auth.msi_endpoint);
            assert_eq!(config.use_azure_cli, auth.use_azure_cli.unwrap_or_default());
            let credentials = config.get_credential_provider();
            assert!(matches!(
                credentials,
                Some(CredentialProvider::TokenCredential(..))
            ));
            assert!(!format!("{credentials:?}").contains("private-value"));
        }
        Ok(())
    }
}
