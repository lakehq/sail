// SPDX-License-Identifier: Apache-2.0

use std::fmt::{Debug, Formatter};
use std::sync::Arc;

use object_store::azure::{AzureCredential, AzureCredentialProvider, MicrosoftAzureBuilder};
use sail_catalog::credentials::CatalogCredentials;
use sail_catalog::error::{CatalogError, CatalogResult};
use tokio::sync::RwLock;

pub struct CachedAzureProvider {
    pub provider: AzureCredentialProvider,
    pub last_token: Option<String>,
}

pub enum OneLakeCredentials {
    Static {
        bearer_token: String,
    },
    Dynamic {
        workspace: String,
        provider: RwLock<Option<CachedAzureProvider>>,
    },
}

// The trait requires `Debug`. A static token is usable exactly as it is printed, and the Azure
// credential provider can hold an account key, so neither reaches the debug output.
impl Debug for OneLakeCredentials {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Static { .. } => f
                .debug_struct("Static")
                .field("bearer_token", &"[REDACTED]")
                .finish(),
            Self::Dynamic { workspace, .. } => f
                .debug_struct("Dynamic")
                .field("workspace", workspace)
                .field("provider", &"[REDACTED]")
                .finish(),
        }
    }
}

async fn fetch_bearer_token(azure_provider: &AzureCredentialProvider) -> CatalogResult<String> {
    let credential = azure_provider
        .get_credential()
        .await
        .map_err(|e| CatalogError::External(format!("Failed to get OneLake token: {e}")))?;
    match credential.as_ref() {
        AzureCredential::BearerToken(token) => Ok(token.clone()),
        AzureCredential::AccessKey(_) | AzureCredential::SASToken(_) => Err(
            CatalogError::External(
                "OneLake catalog requires Microsoft Entra bearer token authentication; Azure access keys and SAS tokens are not supported"
                    .to_string(),
            ),
        ),
    }
}

#[async_trait::async_trait]
impl CatalogCredentials for OneLakeCredentials {
    async fn retrieve(&self) -> CatalogResult<Option<String>> {
        match self {
            Self::Static { bearer_token } => Ok(Some(bearer_token.clone())),
            Self::Dynamic {
                workspace,
                provider,
            } => {
                let existing_provider = {
                    let guard = provider.read().await;
                    guard.as_ref().map(|cached| cached.provider.clone())
                };
                if let Some(azure_provider) = existing_provider {
                    let token = fetch_bearer_token(&azure_provider).await?;
                    let mut guard = provider.write().await;
                    if let Some(cached) = guard.as_mut()
                        && Arc::ptr_eq(&cached.provider, &azure_provider)
                    {
                        cached.last_token = Some(token.clone());
                    }
                    return Ok(Some(token));
                }

                let mut guard = provider.write().await;
                if let Some(cached) = guard.as_ref() {
                    let azure_provider = cached.provider.clone();
                    let token = fetch_bearer_token(&azure_provider).await?;
                    if let Some(cached) = guard.as_mut() {
                        cached.last_token = Some(token.clone());
                    }
                    return Ok(Some(token));
                }

                let mut builder = MicrosoftAzureBuilder::from_env()
                    .with_account("onelake")
                    .with_container_name(workspace)
                    .with_use_fabric_endpoint(true);

                if std::env::var("AZURE_STORAGE_TOKEN").is_err()
                    && let Ok(token) = std::env::var("AZURE_ACCESS_TOKEN")
                {
                    builder = builder.with_bearer_token_authorization(token);
                }

                let store = builder.build().map_err(|e| {
                    CatalogError::External(format!(
                        "Failed to build OneLake Azure credential provider: {e}"
                    ))
                })?;
                let built = store.credentials().clone();
                let token = fetch_bearer_token(&built).await?;
                *guard = Some(CachedAzureProvider {
                    provider: built,
                    last_token: Some(token.clone()),
                });
                Ok(Some(token))
            }
        }
    }

    async fn invalidate(&self, rejected: &str) {
        if let Self::Dynamic { provider, .. } = self {
            let mut guard = provider.write().await;
            if guard
                .as_ref()
                .is_some_and(|cached| cached.last_token.as_deref() == Some(rejected))
            {
                *guard = None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use object_store::StaticCredentialProvider;

    use super::*;

    #[test]
    fn debug_output_hides_the_static_token() {
        let credentials = OneLakeCredentials::Static {
            bearer_token: "s3cr3t-token".to_string(),
        };
        let output = format!("{credentials:?}");
        assert!(
            !output.contains("s3cr3t-token"),
            "unexpected debug output: {output}"
        );
    }

    #[test]
    fn debug_output_keeps_the_workspace_and_hides_the_provider() {
        let provider: AzureCredentialProvider = Arc::new(StaticCredentialProvider::new(
            AzureCredential::BearerToken("s3cr3t-token".to_string()),
        ));
        let credentials = OneLakeCredentials::Dynamic {
            workspace: "my-workspace".to_string(),
            provider: tokio::sync::RwLock::new(Some(CachedAzureProvider {
                provider,
                last_token: Some("s3cr3t-token".to_string()),
            })),
        };
        let output = format!("{credentials:?}");
        assert!(
            output.contains("my-workspace") && !output.contains("s3cr3t-token"),
            "unexpected debug output: {output}"
        );
    }
}
