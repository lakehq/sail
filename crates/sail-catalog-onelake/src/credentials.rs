// SPDX-License-Identifier: Apache-2.0

use std::fmt::{Debug, Formatter};
use std::sync::Arc;

use sail_catalog::credentials::CatalogCredentials;
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_object_store::azure::OneLakeCredentialProvider;
use tokio::sync::OnceCell;

pub enum OneLakeCredentials {
    Static {
        bearer_token: String,
    },
    Dynamic {
        workspace: String,
        provider: OnceCell<Arc<OneLakeCredentialProvider>>,
    },
}

// The trait requires `Debug`. A static token is usable exactly as it is printed, and the Azure
// credential provider may hold client secrets, so neither reaches the debug output.
impl Debug for OneLakeCredentials {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Static { .. } => f
                .debug_struct("Static")
                .field("bearer_token", &"[REDACTED]")
                .finish(),
            Self::Dynamic { .. } => f
                .debug_struct("Dynamic")
                .field("provider", &"[REDACTED]")
                .finish(),
        }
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
                let provider = provider
                    .get_or_try_init(|| async {
                        let inner =
                            OneLakeCredentialProvider::from_env(workspace).map_err(|e| {
                                CatalogError::External(format!(
                                    "Failed to build OneLake Azure credential provider: {e}"
                                ))
                            })?;
                        Ok::<Arc<OneLakeCredentialProvider>, CatalogError>(Arc::new(inner))
                    })
                    .await?;

                let token = provider.get_bearer_token().await.map_err(|e| {
                    CatalogError::External(format!("Failed to get OneLake token: {e}"))
                })?;

                Ok(Some(token))
            }
        }
    }

    async fn invalidate(&self, rejected: &str) {
        if let Self::Dynamic { provider, .. } = self
            && let Some(provider) = provider.get()
        {
            provider.invalidate_if_matching(rejected).await;
        }
    }
}

#[cfg(test)]
mod tests {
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
    fn debug_output_hides_the_dynamic_provider() {
        let credentials = OneLakeCredentials::Dynamic {
            workspace: "private-workspace".to_string(),
            provider: OnceCell::new(),
        };
        let output = format!("{credentials:?}");
        assert!(
            output.contains("Dynamic") && !output.contains("private-workspace"),
            "unexpected debug output: {output}"
        );
    }
}
