// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::common::{Result, plan_datafusion_err};
use datafusion_common::plan_err;
use sail_catalog::credentials::{
    BasicCatalogCredentials, CatalogCredentials, EmptyCatalogCredentials, FileCatalogCredentials,
    StaticCatalogCredentials,
};
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::manager::{CatalogManager, CatalogManagerOptions};
use sail_catalog::provider::{
    CachingCatalogProvider, CatalogCacheManager, CatalogProvider, RuntimeAwareCatalogProvider,
};
use sail_catalog_glue::{GlueCatalogConfig, GlueCatalogProvider};
use sail_catalog_hms::{HmsCatalogConfig, HmsCatalogProvider};
use sail_catalog_iceberg::{IcebergRestCatalogOptions, IcebergRestCatalogProvider, SigV4Options};
use sail_catalog_memory::MemoryCatalogProvider;
use sail_catalog_onelake::{OneLakeApiKind, OneLakeCatalogProvider};
use sail_catalog_system::{SYSTEM_CATALOG_NAME, SystemCatalogProvider};
use sail_catalog_unity::{UnityCatalogConfig, UnityCatalogOptions, UnityCatalogProvider};
use sail_common::config::{AppConfig, CacheType, CatalogCacheConfig, CatalogType, OneLakeApi};
use sail_common::runtime::RuntimeHandle;
use secrecy::{ExposeSecret, SecretString};

pub fn create_catalog_manager(
    config: &AppConfig,
    runtime: RuntimeHandle,
    cache_manager: Arc<CatalogCacheManager>,
) -> Result<CatalogManager> {
    let mut catalogs = config
        .catalog
        .list
        .iter()
        .map(|x| -> CatalogResult<(String, Arc<dyn CatalogProvider>)> {
            match x {
                CatalogType::Memory {
                    name,
                    initial_database,
                    initial_database_comment,
                } => {
                    let provider = MemoryCatalogProvider::new(
                        name.clone(),
                        initial_database.clone().try_into()?,
                        initial_database_comment.clone(),
                    );
                    Ok((name.clone(), Arc::new(provider)))
                }
                CatalogType::IcebergRest {
                    name,
                    uri,
                    warehouse,
                    prefix,
                    namespace_separator,
                    access_delegation,
                    oauth_access_token,
                    bearer_access_token,
                    bearer_access_token_file,
                    username,
                    password,
                    sigv4_enabled,
                    signing_region,
                    signing_name,
                    vended_credentials,
                    cache,
                } => {
                    let mut properties = HashMap::new();
                    properties.insert("uri".to_string(), uri.to_string());
                    if let Some(warehouse) = warehouse {
                        properties.insert("warehouse".to_string(), warehouse.to_string());
                    }
                    if let Some(prefix) = prefix {
                        properties.insert("prefix".to_string(), prefix.to_string());
                    }
                    if let Some(namespace_separator) = namespace_separator {
                        properties.insert(
                            "namespace-separator".to_string(),
                            namespace_separator.to_string(),
                        );
                    }
                    if let Some(access_delegation) = access_delegation {
                        properties.insert(
                            "access-delegation".to_string(),
                            access_delegation.to_string(),
                        );
                    }
                    let credentials = iceberg_rest_credentials(
                        bearer_access_token_file.as_ref(),
                        bearer_access_token.as_ref(),
                        oauth_access_token.as_ref(),
                        username.as_ref(),
                        password.as_ref(),
                    )?;

                    let sigv4 = sigv4_enabled.unwrap_or(false).then(|| SigV4Options {
                        region: signing_region.clone(),
                        service: signing_name
                            .clone()
                            .unwrap_or_else(|| "execute-api".to_string()),
                    });

                    wrap_remote_catalog_provider(name, cache, &cache_manager, &runtime, || {
                        IcebergRestCatalogProvider::new(
                            name.to_string(),
                            IcebergRestCatalogOptions {
                                credentials,
                                properties,
                                sigv4,
                                vended_credentials: *vended_credentials,
                            },
                        )
                    })
                }
                CatalogType::Unity {
                    name,
                    uri,
                    default_catalog,
                    token,
                    user_agent,
                    vended_credentials,
                    cache,
                } => wrap_remote_catalog_provider(name, cache, &cache_manager, &runtime, || {
                    let options = user_agent.as_ref().map(|user_agent| {
                        HashMap::from([("user_agent".to_string(), user_agent.clone())])
                    });
                    let config = UnityCatalogConfig::new(uri.clone(), token, options)?;
                    let credentials = config
                        .get_credential_provider()
                        .map(|credentials| Arc::new(credentials) as Arc<dyn CatalogCredentials>)
                        .unwrap_or_else(|| Arc::new(EmptyCatalogCredentials));
                    let default_catalog = default_catalog
                        .clone()
                        .unwrap_or_else(|| "unity".to_string());
                    UnityCatalogProvider::new(
                        name.to_string(),
                        UnityCatalogOptions {
                            default_catalog,
                            uri: config.uri,
                            credentials,
                            user_agent: config.user_agent,
                            vended_credentials: *vended_credentials,
                            allow_http_url: config.allow_http_url,
                        },
                    )
                }),
                CatalogType::OneLake {
                    name,
                    url,
                    api,
                    bearer_token,
                    vended_credentials,
                    cache,
                } => {
                    // Parse URL format:
                    //   - `workspace/item.type`: friendly names (e.g. "duckrun/data.lakehouse")
                    //   - `workspaceId/itemId`: GUIDs (e.g. "8f.../3a...")
                    //   - `http[s]://<host>[:<port>][/<prefix>]/<workspace>/<item>`: explicit
                    //     OneLake endpoint override (used for integration testing and custom
                    //     gateways).
                    let (endpoint_override, workspace, item) = parse_onelake_catalog_url(url)?;

                    // Friendly form: ("data.Lakehouse" -> name="data", type=Some("Lakehouse"))
                    // GUID form: ("data" -> name="data", type=None)
                    let (item_name, item_type) = match item.split_once('.') {
                        Some((name, item_type)) => (name.to_string(), Some(item_type.to_string())),
                        None => (item, None),
                    };

                    let token = bearer_token.as_ref().map(|t| t.expose_secret().to_string());
                    let api = match api {
                        OneLakeApi::Delta => OneLakeApiKind::Delta,
                        OneLakeApi::Iceberg => OneLakeApiKind::Iceberg,
                    };
                    wrap_remote_catalog_provider(name, cache, &cache_manager, &runtime, || {
                        match endpoint_override {
                            Some(endpoint) => OneLakeCatalogProvider::new_with_endpoint(
                                name.clone(),
                                workspace,
                                item_name,
                                item_type,
                                api,
                                token.clone(),
                                *vended_credentials,
                                Some(endpoint),
                            ),
                            None => OneLakeCatalogProvider::new(
                                name.clone(),
                                workspace,
                                item_name,
                                item_type,
                                api,
                                token.clone(),
                                *vended_credentials,
                            ),
                        }
                    })
                }
                CatalogType::Glue {
                    name,
                    catalog_id,
                    region,
                    endpoint_url,
                    vended_credentials: _,
                    cache,
                } => {
                    let config = GlueCatalogConfig {
                        catalog_id: catalog_id.clone(),
                        region: region.clone(),
                        endpoint_url: endpoint_url.clone(),
                    };
                    wrap_remote_catalog_provider(name, cache, &cache_manager, &runtime, || {
                        Ok(GlueCatalogProvider::new(name.to_string(), config))
                    })
                }
                CatalogType::HiveMetastore {
                    name,
                    uris,
                    thrift_transport,
                    auth,
                    kerberos_service_principal,
                    min_sasl_qop,
                    connect_timeout_secs,
                    vended_credentials: _,
                    cache,
                } => {
                    let config = HmsCatalogConfig {
                        uris: uris.clone(),
                        thrift_transport: thrift_transport.clone(),
                        auth: auth.clone(),
                        kerberos_service_principal: kerberos_service_principal.clone(),
                        min_sasl_qop: min_sasl_qop.clone(),
                        connect_timeout_secs: *connect_timeout_secs,
                    };
                    wrap_remote_catalog_provider(name, cache, &cache_manager, &runtime, || {
                        HmsCatalogProvider::try_new(name.to_string(), config)
                    })
                }
            }
        })
        .collect::<CatalogResult<HashMap<_, _>>>()
        .map_err(|e| plan_datafusion_err!("failed to create catalog: {e}"))?;
    let default_catalog = if let Some(name) = config.catalog.default_catalog.as_ref() {
        name.clone()
    } else {
        let mut keys = catalogs.keys();
        if let Some(name) = keys.next() {
            if keys.next().is_none() {
                name.clone()
            } else {
                return plan_err!(
                    "cannot infer default catalog when multiple catalogs are defined"
                );
            }
        } else {
            return plan_err!("no catalogs are defined to infer default catalog");
        }
    };
    if catalogs
        .insert(
            SYSTEM_CATALOG_NAME.to_string(),
            Arc::new(SystemCatalogProvider),
        )
        .is_some()
    {
        return Err(plan_datafusion_err!(
            "cannot define catalog with reserved name: {}",
            SYSTEM_CATALOG_NAME
        ));
    }
    let options = CatalogManagerOptions {
        catalogs,
        default_catalog,
        default_database: config.catalog.default_database.clone(),
        global_temporary_database: config.catalog.global_temporary_database.clone(),
    };
    CatalogManager::try_new(options)
        .map_err(|e| plan_datafusion_err!("failed to create catalog manager: {e}"))
}

fn parse_onelake_catalog_url(raw: &str) -> CatalogResult<(Option<String>, String, String)> {
    let trimmed = raw.trim();
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        let parsed = url::Url::parse(trimmed).map_err(|e| {
            CatalogError::InvalidArgument(format!("Invalid OneLake URL `{trimmed}`: {e}"))
        })?;
        let segments: Vec<&str> = parsed
            .path_segments()
            .map(|it| it.filter(|s| !s.is_empty()).collect())
            .unwrap_or_default();
        let Some((&item, rest)) = segments.split_last() else {
            return Err(CatalogError::InvalidArgument(format!(
                "Invalid OneLake URL `{trimmed}`: expected `<base>/<workspace>/<item>`"
            )));
        };
        let Some((&workspace, prefix_segments)) = rest.split_last() else {
            return Err(CatalogError::InvalidArgument(format!(
                "Invalid OneLake URL `{trimmed}`: expected `<base>/<workspace>/<item>`"
            )));
        };
        let origin = parsed.origin().ascii_serialization();
        let base_endpoint = if prefix_segments.is_empty() {
            origin
        } else {
            format!("{origin}/{}", prefix_segments.join("/"))
        };
        return Ok((Some(base_endpoint), workspace.to_string(), item.to_string()));
    }
    let trimmed = trimmed.trim_end_matches('/');
    let Some((workspace, item)) = trimmed.split_once('/') else {
        return Err(CatalogError::InvalidArgument(format!(
            "Invalid OneLake URL format: expected 'workspace/item.type' or 'workspaceId/itemId', got '{raw}'"
        )));
    };
    if workspace.is_empty() || item.is_empty() || item.contains('/') {
        return Err(CatalogError::InvalidArgument(format!(
            "Invalid OneLake URL format: expected 'workspace/item.type' or 'workspaceId/itemId', got '{raw}'"
        )));
    }
    Ok((None, workspace.to_string(), item.to_string()))
}

fn wrap_remote_catalog_provider<P, F>(
    name: &str,
    cache_config: &CatalogCacheConfig,
    cache_manager: &CatalogCacheManager,
    runtime: &RuntimeHandle,
    initializer: F,
) -> CatalogResult<(String, Arc<dyn CatalogProvider>)>
where
    P: CatalogProvider + 'static,
    F: FnOnce() -> CatalogResult<P>,
{
    let runtime_aware =
        RuntimeAwareCatalogProvider::try_new(initializer, runtime.primary().clone())?;
    let provider =
        wrap_catalog_provider(Arc::new(runtime_aware), name, cache_config, cache_manager)?;
    Ok((name.to_string(), provider))
}

fn wrap_catalog_provider(
    inner: Arc<dyn CatalogProvider>,
    name: &str,
    cache_config: &CatalogCacheConfig,
    cache_manager: &CatalogCacheManager,
) -> CatalogResult<Arc<dyn CatalogProvider>> {
    let has_global = matches!(cache_config.database_cache_type, CacheType::Global)
        || matches!(cache_config.table_cache_type, CacheType::Global)
        || matches!(cache_config.view_cache_type, CacheType::Global);

    let has_session = matches!(cache_config.database_cache_type, CacheType::Session)
        || matches!(cache_config.table_cache_type, CacheType::Session)
        || matches!(cache_config.view_cache_type, CacheType::Session);

    if !has_global && !has_session {
        return Ok(inner);
    }

    let global_bundle = if has_global {
        let mut bundle = cache_manager.get_cache(name)?;
        if bundle.is_none() {
            let new_bundle = Arc::new(sail_catalog::provider::CatalogCacheBundle::new(
                cache_config,
            ));
            cache_manager.set_cache(name.to_string(), new_bundle.clone())?;
            bundle = Some(new_bundle);
        }
        bundle
    } else {
        None
    };

    let provider = CachingCatalogProvider::new(inner, cache_config.clone(), global_bundle);
    Ok(Arc::new(provider))
}

/// Credentials for an Iceberg REST catalog. A token file takes precedence over
/// a static token: its contents are re-read per request, so a rotated projected
/// service account token is picked up without a restart. Basic authentication
/// uses a different `Authorization` scheme, so it is rejected together with the
/// token options instead of one silently winning over the other.
fn iceberg_rest_credentials(
    bearer_access_token_file: Option<&String>,
    bearer_access_token: Option<&SecretString>,
    oauth_access_token: Option<&SecretString>,
    username: Option<&String>,
    password: Option<&SecretString>,
) -> CatalogResult<Arc<dyn CatalogCredentials>> {
    match (username, password) {
        (Some(username), Some(password)) => {
            if bearer_access_token_file.is_some()
                || bearer_access_token.is_some()
                || oauth_access_token.is_some()
            {
                return Err(CatalogError::InvalidArgument(
                    "Iceberg REST catalog options 'username' and 'password' cannot be \
                     combined with a token option"
                        .to_string(),
                ));
            }
            return Ok(Arc::new(BasicCatalogCredentials::new(
                username,
                password.expose_secret(),
            )));
        }
        (None, None) => {}
        _ => {
            return Err(CatalogError::InvalidArgument(
                "Iceberg REST catalog options 'username' and 'password' must be set together"
                    .to_string(),
            ));
        }
    }
    if let Some(path) = bearer_access_token_file {
        Ok(Arc::new(FileCatalogCredentials::new(path)) as Arc<dyn CatalogCredentials>)
    } else {
        Ok(bearer_access_token
            .or(oauth_access_token)
            .map(|token| {
                Arc::new(StaticCatalogCredentials::new(
                    token.expose_secret().to_string(),
                )) as Arc<dyn CatalogCredentials>
            })
            .unwrap_or_else(|| Arc::new(EmptyCatalogCredentials)))
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use sail_common::config::{AppConfig, CatalogCacheConfig, CatalogType};

    use super::*;

    #[tokio::test]
    async fn test_create_catalog_manager_with_cache() {
        let mut config = AppConfig::load().unwrap();
        config.catalog.list = vec![CatalogType::HiveMetastore {
            name: "hms".to_string(),
            uris: vec!["localhost:9083".to_string()],
            thrift_transport: None,
            auth: None,
            kerberos_service_principal: None,
            min_sasl_qop: None,
            connect_timeout_secs: None,
            vended_credentials: false,
            cache: CatalogCacheConfig {
                database_cache_type: CacheType::Session,
                ..Default::default()
            },
        }];
        config.catalog.default_catalog = Some("hms".to_string());
        let runtime = RuntimeHandle::current();
        create_catalog_manager(&config, runtime, Arc::new(CatalogCacheManager::new()))
            .expect("catalog manager creation should succeed");
    }

    #[tokio::test]
    async fn test_shared_catalog_cache() {
        let mut config = AppConfig::load().unwrap();
        config.catalog.list = vec![CatalogType::Glue {
            name: "glue".to_string(),
            catalog_id: None,
            region: None,
            endpoint_url: None,
            vended_credentials: false,
            cache: CatalogCacheConfig {
                database_cache_type: CacheType::Global,
                ..Default::default()
            },
        }];

        let runtime = RuntimeHandle::current();
        let cache_manager = Arc::new(CatalogCacheManager::new());

        // First session
        let _ = create_catalog_manager(&config, runtime.clone(), cache_manager.clone())
            .expect("first creation should succeed");
        let bundle1 = cache_manager.get_cache("glue").unwrap().unwrap();

        // Second session
        let _ = create_catalog_manager(&config, runtime.clone(), cache_manager.clone())
            .expect("second creation should succeed");
        let bundle2 = cache_manager.get_cache("glue").unwrap().unwrap();

        // Verify that both sessions reuse the exact same cache bundle rather than
        // creating independent bundles that merely both contain caches.
        assert!(
            Arc::ptr_eq(&bundle1, &bundle2),
            "catalog cache bundle should be shared across sessions"
        );
    }

    #[tokio::test]
    async fn test_session_catalog_cache() {
        let mut config = AppConfig::load().unwrap();
        config.catalog.list = vec![CatalogType::Glue {
            name: "glue".to_string(),
            catalog_id: None,
            region: None,
            endpoint_url: None,
            vended_credentials: false,
            cache: CatalogCacheConfig {
                database_cache_type: CacheType::Session,
                ..Default::default()
            },
        }];

        let runtime = RuntimeHandle::current();
        let cache_manager = Arc::new(CatalogCacheManager::new());

        // Create manager
        let _ = create_catalog_manager(&config, runtime.clone(), cache_manager.clone())
            .expect("creation should succeed");

        // Verify that NOTHING was stored in the global manager
        let bundle = cache_manager.get_cache("glue").unwrap();
        assert!(
            bundle.is_none(),
            "session cache should not be stored in global manager"
        );
    }

    #[tokio::test]
    async fn iceberg_credentials_prefer_the_token_file() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("token");
        std::fs::write(&path, "file-token\n").unwrap();
        let path = path.to_string_lossy().to_string();
        let static_token = SecretString::from("static-token".to_string());

        let credentials =
            iceberg_rest_credentials(Some(&path), Some(&static_token), None, None, None).unwrap();
        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some("file-token".to_string())
        );
    }

    #[tokio::test]
    async fn iceberg_credentials_use_the_static_bearer_token() {
        let token = SecretString::from("static-token".to_string());
        let credentials = iceberg_rest_credentials(None, Some(&token), None, None, None).unwrap();
        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some("static-token".to_string())
        );
    }

    #[tokio::test]
    async fn iceberg_credentials_fall_back_to_the_oauth_token() {
        let token = SecretString::from("oauth-token".to_string());
        let credentials = iceberg_rest_credentials(None, None, Some(&token), None, None).unwrap();
        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some("oauth-token".to_string())
        );
    }

    #[tokio::test]
    async fn iceberg_credentials_are_empty_without_any_token() {
        let credentials = iceberg_rest_credentials(None, None, None, None, None).unwrap();
        assert_eq!(credentials.retrieve().await.unwrap(), None);
    }

    #[tokio::test]
    async fn iceberg_credentials_use_basic_authentication() {
        let username = "user".to_string();
        let password = SecretString::from("pass".to_string());
        let credentials =
            iceberg_rest_credentials(None, None, None, Some(&username), Some(&password)).unwrap();
        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some("dXNlcjpwYXNz".to_string())
        );
        assert_eq!(credentials.scheme(), "Basic");
    }

    #[tokio::test]
    async fn iceberg_credentials_reject_an_incomplete_basic_configuration() {
        let username = "user".to_string();
        let error = iceberg_rest_credentials(None, None, None, Some(&username), None).unwrap_err();
        assert!(
            matches!(&error, CatalogError::InvalidArgument(message) if message.contains("must be set together")),
            "unexpected error: {error:?}"
        );
    }

    #[tokio::test]
    async fn iceberg_credentials_reject_basic_authentication_with_a_token() {
        let username = "user".to_string();
        let password = SecretString::from("pass".to_string());
        let token = SecretString::from("static-token".to_string());
        let error =
            iceberg_rest_credentials(None, Some(&token), None, Some(&username), Some(&password))
                .unwrap_err();
        assert!(
            matches!(&error, CatalogError::InvalidArgument(message) if message.contains("cannot be combined")),
            "unexpected error: {error:?}"
        );
    }
}
