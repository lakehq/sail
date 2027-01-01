// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap};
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
use sail_catalog_iceberg::{
    IcebergRestCatalogOptions, IcebergRestCatalogProvider, OAuthCatalogCredentials, OAuthOptions,
    REST_CATALOG_PROP_HEADER_PREFIX, REST_CATALOG_PROP_PAGE_SIZE, SigV4Options,
    resolve_oauth_token_url, same_http_origin, validate_custom_headers,
};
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
                    rest_page_size,
                    access_delegation,
                    bearer_access_token,
                    bearer_access_token_file,
                    oauth,
                    username,
                    password,
                    sigv4_enabled,
                    signing_region,
                    signing_name,
                    headers,
                    vended_credentials,
                    cache,
                } => {
                    validate_custom_headers(headers)?;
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
                    if let Some(rest_page_size) = rest_page_size {
                        properties.insert(
                            REST_CATALOG_PROP_PAGE_SIZE.to_string(),
                            rest_page_size.to_string(),
                        );
                    }
                    if let Some(access_delegation) = access_delegation {
                        properties.insert(
                            "access-delegation".to_string(),
                            access_delegation.to_string(),
                        );
                    }
                    for (header_name, header_value) in headers {
                        properties.insert(
                            format!("{REST_CATALOG_PROP_HEADER_PREFIX}{header_name}"),
                            header_value.expose_secret().to_string(),
                        );
                    }
                    let sigv4 = sigv4_enabled.unwrap_or(false).then(|| SigV4Options {
                        region: signing_region.clone(),
                        service: signing_name
                            .clone()
                            .unwrap_or_else(|| "execute-api".to_string()),
                    });

                    wrap_remote_catalog_provider(
                        name,
                        cache,
                        &cache_manager,
                        &runtime,
                        || {
                            let credentials = iceberg_rest_credentials(
                                uri,
                                IcebergRestAuthConfig {
                                    bearer_access_token_file: bearer_access_token_file.as_ref(),
                                    bearer_access_token: bearer_access_token.as_ref(),
                                    oauth_client_id: oauth.oauth_client_id.as_ref(),
                                    oauth_client_secret: oauth.oauth_client_secret.as_ref(),
                                    oauth_server_uri: oauth.oauth_server_uri.as_ref(),
                                    oauth_scope: oauth.oauth_scope.as_ref(),
                                    oauth_audience: oauth.oauth_audience.as_ref(),
                                    oauth_resource: oauth.oauth_resource.as_ref(),
                                    username: username.as_ref(),
                                    password: password.as_ref(),
                                    headers: Some(headers),
                                },
                            )?;
                            IcebergRestCatalogProvider::new(
                                name.to_string(),
                                IcebergRestCatalogOptions {
                                    credentials,
                                    properties,
                                    sigv4,
                                    vended_credentials: *vended_credentials,
                                },
                            )
                        },
                    )
                }
                CatalogType::Unity {
                    name,
                    uri,
                    default_catalog,
                    token,
                    user_agent,
                    vended_credentials,
                    cache,
                } => wrap_remote_catalog_provider(
                    name,
                    cache,
                    &cache_manager,
                    &runtime,
                    || {
                        let options = user_agent.as_ref().map(|user_agent| {
                            HashMap::from([("user_agent".to_string(), user_agent.clone())])
                        });
                        let config = UnityCatalogConfig::new(uri.clone(), token, options)?;
                        let credentials = config
                            .get_credential_provider()
                            .map(|credentials| {
                                Arc::new(credentials) as Arc<dyn CatalogCredentials>
                            })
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
                            },
                        )
                    },
                ),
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
                    //   - `workspaceId/itemId`: GUIDs (e.g. "8f.../3a...").
                    // GUID form is required when the workspace has friendly-name support disabled,
                    // because the data/metadata paths are then GUID-addressed at the storage layer.
                    let (workspace, item) = url.split_once('/').ok_or_else(|| {
                        plan_datafusion_err!(
                            "Invalid OneLake URL format: expected 'workspace/item.type' or 'workspaceId/itemId', got '{}'",
                            url
                        )
                    })?;

                    // Friendly form: ("data.Lakehouse" -> name="data", type=Some("Lakehouse"))
                    // GUID form: ("data" -> name="data", type=None)
                    let (item_name, item_type) = match item.split_once('.') {
                        Some((name, item_type)) => (name, Some(item_type.to_string())),
                        None => (item, None),
                    };

                    let token = bearer_token.as_ref().map(|t| t.expose_secret().to_string());
                    let api = match api {
                        OneLakeApi::Delta => OneLakeApiKind::Delta,
                        OneLakeApi::Iceberg => OneLakeApiKind::Iceberg,
                    };
                    wrap_remote_catalog_provider(
                        name,
                        cache,
                        &cache_manager,
                        &runtime,
                        || {
                            OneLakeCatalogProvider::new(
                                name.clone(),
                                workspace.to_string(),
                                item_name.to_string(),
                                item_type,
                                api,
                                token.clone(),
                                *vended_credentials,
                            )
                        },
                    )
                }
                CatalogType::Glue {
                    name,
                    catalog_id,
                    region,
                    endpoint_url,
                    vended_credentials,
                    cache,
                } => {
                    let config = GlueCatalogConfig {
                        catalog_id: catalog_id.clone(),
                        region: region.clone(),
                        endpoint_url: endpoint_url.clone(),
                        vended_credentials: *vended_credentials,
                    };
                    wrap_remote_catalog_provider(name, cache, &cache_manager, &runtime, || {
                        Ok(GlueCatalogProvider::new(name.to_string(), config))
                    })
                }
                CatalogType::HiveMetastore {
                    name,
                    uris,
                    version,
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
                        version: version.clone(),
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

#[derive(Default)]
struct IcebergRestAuthConfig<'a> {
    bearer_access_token_file: Option<&'a String>,
    bearer_access_token: Option<&'a SecretString>,
    oauth_client_id: Option<&'a String>,
    oauth_client_secret: Option<&'a SecretString>,
    oauth_server_uri: Option<&'a String>,
    oauth_scope: Option<&'a String>,
    oauth_audience: Option<&'a String>,
    oauth_resource: Option<&'a String>,
    username: Option<&'a String>,
    password: Option<&'a SecretString>,
    headers: Option<&'a BTreeMap<String, SecretString>>,
}

/// Credentials for an Iceberg REST catalog. A token file takes precedence over
/// a static bearer token: its contents are re-read per request, so a rotated
/// projected service account token is picked up without a restart. HTTP Basic
/// authentication and OAuth 2.0 client credentials cannot be combined with each
/// other or with bearer token options.
fn iceberg_rest_credentials(
    uri: &str,
    auth: IcebergRestAuthConfig<'_>,
) -> CatalogResult<Arc<dyn CatalogCredentials>> {
    let has_bearer = auth.bearer_access_token_file.is_some() || auth.bearer_access_token.is_some();
    let has_oauth_aux = auth.oauth_server_uri.is_some()
        || auth.oauth_scope.is_some()
        || auth.oauth_audience.is_some()
        || auth.oauth_resource.is_some();
    let has_oauth =
        auth.oauth_client_id.is_some() || auth.oauth_client_secret.is_some() || has_oauth_aux;

    match (auth.username, auth.password) {
        (Some(username), Some(password)) => {
            if has_bearer || has_oauth {
                return Err(CatalogError::InvalidArgument(
                    "Iceberg REST catalog options 'username' and 'password' cannot be \
                     combined with bearer token or OAuth options"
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

    match (auth.oauth_client_id, auth.oauth_client_secret) {
        (client_id, Some(client_secret)) => {
            if has_bearer {
                return Err(CatalogError::InvalidArgument(
                    "Iceberg REST catalog OAuth options cannot be combined with \
                     bearer token options"
                        .to_string(),
                ));
            }
            let token_url =
                resolve_oauth_token_url(uri, auth.oauth_server_uri.map(String::as_str))?;
            let oauth_headers = auth
                .headers
                .filter(|_| same_http_origin(uri, &token_url))
                .cloned()
                .unwrap_or_default();
            let credentials = OAuthCatalogCredentials::try_new(OAuthOptions {
                token_url,
                client_id: client_id.cloned(),
                client_secret: client_secret.clone(),
                scope: auth.oauth_scope.cloned(),
                audience: auth.oauth_audience.cloned(),
                resource: auth.oauth_resource.cloned(),
                headers: oauth_headers,
            })?;
            return Ok(Arc::new(credentials));
        }
        (Some(_), None) => {
            return Err(CatalogError::InvalidArgument(
                "Iceberg REST catalog option 'oauth_client_id' requires \
                 'oauth_client_secret'"
                    .to_string(),
            ));
        }
        (None, None) => {
            if has_oauth_aux {
                return Err(CatalogError::InvalidArgument(
                    "Iceberg REST catalog OAuth options ('oauth_server_uri', 'oauth_scope', \
                     'oauth_audience', 'oauth_resource') require 'oauth_client_secret'"
                        .to_string(),
                ));
            }
        }
    }

    if let Some(path) = auth.bearer_access_token_file {
        Ok(Arc::new(FileCatalogCredentials::new(path)) as Arc<dyn CatalogCredentials>)
    } else if let Some(token) = auth.bearer_access_token {
        Ok(Arc::new(StaticCatalogCredentials::new(
            token.expose_secret().to_string(),
        )) as Arc<dyn CatalogCredentials>)
    } else {
        Ok(Arc::new(EmptyCatalogCredentials))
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
            version: None,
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

    const TEST_CATALOG_URI: &str = "https://catalog.example.com/api/catalog";

    #[tokio::test]
    async fn iceberg_credentials_prefer_the_token_file() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("token");
        std::fs::write(&path, "file-token\n").unwrap();
        let path = path.to_string_lossy().to_string();
        let static_token = SecretString::from("static-token".to_string());

        let credentials = iceberg_rest_credentials(
            TEST_CATALOG_URI,
            IcebergRestAuthConfig {
                bearer_access_token_file: Some(&path),
                bearer_access_token: Some(&static_token),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some("file-token".to_string())
        );
    }

    #[tokio::test]
    async fn iceberg_credentials_use_the_static_bearer_token() {
        let token = SecretString::from("static-token".to_string());
        let credentials = iceberg_rest_credentials(
            TEST_CATALOG_URI,
            IcebergRestAuthConfig {
                bearer_access_token: Some(&token),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some("static-token".to_string())
        );
    }

    #[tokio::test]
    async fn iceberg_credentials_are_empty_without_any_token() {
        let credentials =
            iceberg_rest_credentials(TEST_CATALOG_URI, IcebergRestAuthConfig::default()).unwrap();
        assert_eq!(credentials.retrieve().await.unwrap(), None);
    }

    #[tokio::test]
    async fn iceberg_credentials_use_basic_authentication() {
        let username = "user".to_string();
        let password = SecretString::from("pass".to_string());
        let credentials = iceberg_rest_credentials(
            TEST_CATALOG_URI,
            IcebergRestAuthConfig {
                username: Some(&username),
                password: Some(&password),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some("dXNlcjpwYXNz".to_string())
        );
        assert_eq!(credentials.scheme(), "Basic");
    }

    #[tokio::test]
    async fn iceberg_credentials_reject_an_incomplete_basic_configuration() {
        let username = "user".to_string();
        let error = iceberg_rest_credentials(
            TEST_CATALOG_URI,
            IcebergRestAuthConfig {
                username: Some(&username),
                ..Default::default()
            },
        )
        .unwrap_err();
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
        let error = iceberg_rest_credentials(
            TEST_CATALOG_URI,
            IcebergRestAuthConfig {
                bearer_access_token: Some(&token),
                username: Some(&username),
                password: Some(&password),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(
            matches!(&error, CatalogError::InvalidArgument(message) if message.contains("cannot be combined")),
            "unexpected error: {error:?}"
        );
    }

    #[tokio::test]
    async fn iceberg_credentials_accept_valid_oauth_configuration() {
        let client_id = "client-id".to_string();
        let client_secret = SecretString::from("client-secret".to_string());
        let scope = "PRINCIPAL_ROLE:ALL".to_string();
        let credentials = iceberg_rest_credentials(
            TEST_CATALOG_URI,
            IcebergRestAuthConfig {
                oauth_client_id: Some(&client_id),
                oauth_client_secret: Some(&client_secret),
                oauth_scope: Some(&scope),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(credentials.scheme(), "Bearer");

        let horizon_pat = SecretString::from("ver:1-hint:abc:secret-token".to_string());
        let horizon_scope = "session:role:DATA_ENGINEER".to_string();
        let secret_only = iceberg_rest_credentials(
            TEST_CATALOG_URI,
            IcebergRestAuthConfig {
                oauth_client_secret: Some(&horizon_pat),
                oauth_scope: Some(&horizon_scope),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(secret_only.scheme(), "Bearer");
    }

    #[tokio::test]
    async fn iceberg_credentials_reject_incomplete_or_conflicting_oauth_configuration() {
        let client_id = "client-id".to_string();
        let client_secret = SecretString::from("client-secret".to_string());
        let server_uri = "https://idp.example.com/oauth2/token".to_string();
        let token = SecretString::from("static-token".to_string());
        let username = "user".to_string();
        let password = SecretString::from("pass".to_string());

        let missing_secret = iceberg_rest_credentials(
            TEST_CATALOG_URI,
            IcebergRestAuthConfig {
                oauth_client_id: Some(&client_id),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(
            matches!(&missing_secret, CatalogError::InvalidArgument(msg) if msg.contains("requires 'oauth_client_secret'")),
            "unexpected error: {missing_secret:?}"
        );

        let orphan_server_uri = iceberg_rest_credentials(
            TEST_CATALOG_URI,
            IcebergRestAuthConfig {
                oauth_server_uri: Some(&server_uri),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(
            matches!(&orphan_server_uri, CatalogError::InvalidArgument(msg) if msg.contains("require 'oauth_client_secret'")),
            "unexpected error: {orphan_server_uri:?}"
        );

        let with_bearer = iceberg_rest_credentials(
            TEST_CATALOG_URI,
            IcebergRestAuthConfig {
                bearer_access_token: Some(&token),
                oauth_client_id: Some(&client_id),
                oauth_client_secret: Some(&client_secret),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(
            matches!(&with_bearer, CatalogError::InvalidArgument(msg) if msg.contains("cannot be combined")),
            "unexpected error: {with_bearer:?}"
        );

        let secret_only_with_bearer = iceberg_rest_credentials(
            TEST_CATALOG_URI,
            IcebergRestAuthConfig {
                bearer_access_token: Some(&token),
                oauth_client_secret: Some(&client_secret),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(
            matches!(&secret_only_with_bearer, CatalogError::InvalidArgument(msg) if msg.contains("cannot be combined")),
            "unexpected error: {secret_only_with_bearer:?}"
        );

        let with_basic = iceberg_rest_credentials(
            TEST_CATALOG_URI,
            IcebergRestAuthConfig {
                oauth_client_id: Some(&client_id),
                oauth_client_secret: Some(&client_secret),
                username: Some(&username),
                password: Some(&password),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(
            matches!(&with_basic, CatalogError::InvalidArgument(msg) if msg.contains("cannot be combined")),
            "unexpected error: {with_basic:?}"
        );

        let secret_only_with_basic = iceberg_rest_credentials(
            TEST_CATALOG_URI,
            IcebergRestAuthConfig {
                oauth_client_secret: Some(&client_secret),
                username: Some(&username),
                password: Some(&password),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(
            matches!(&secret_only_with_basic, CatalogError::InvalidArgument(msg) if msg.contains("cannot be combined")),
            "unexpected error: {secret_only_with_basic:?}"
        );
    }

    #[test]
    fn test_iceberg_rest_oauth_headers_only_forwarded_to_same_origin_token_endpoint() {
        let client_id = "cid".to_string();
        let client_secret = SecretString::from("csec".to_string());
        let headers = BTreeMap::from([(
            "Polaris-Realm".to_string(),
            SecretString::from("REALM_B".to_string()),
        )]);

        let same_origin = iceberg_rest_credentials(
            TEST_CATALOG_URI,
            IcebergRestAuthConfig {
                oauth_client_id: Some(&client_id),
                oauth_client_secret: Some(&client_secret),
                headers: Some(&headers),
                ..Default::default()
            },
        )
        .unwrap();
        let same_debug = format!("{same_origin:?}");
        assert!(same_debug.contains("Polaris-Realm"), "{same_debug}");
        assert!(!same_debug.contains("REALM_B"), "{same_debug}");

        let external_idp = "https://idp.other-domain.example/oauth2/token".to_string();
        let cross_origin = iceberg_rest_credentials(
            TEST_CATALOG_URI,
            IcebergRestAuthConfig {
                oauth_client_id: Some(&client_id),
                oauth_client_secret: Some(&client_secret),
                oauth_server_uri: Some(&external_idp),
                headers: Some(&headers),
                ..Default::default()
            },
        )
        .unwrap();
        let cross_debug = format!("{cross_origin:?}");
        assert!(!cross_debug.contains("Polaris-Realm"), "{cross_debug}");
    }
}
