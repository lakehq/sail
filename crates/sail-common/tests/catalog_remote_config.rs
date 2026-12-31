// SPDX-License-Identifier: Apache-2.0

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use sail_common::config::{AppConfig, CacheType, CatalogType, IcebergRestOAuthConfig};
use secrecy::ExposeSecret;

#[test]
fn test_remote_catalogs_default_vended_credentials_to_false() {
    let cases = [
        r#"{"type": "iceberg_rest", "name": "rest", "uri": "http://localhost:8181"}"#,
        r#"{"type": "unity", "name": "uc"}"#,
        r#"{"type": "onelake", "name": "ol", "url": "https://onelake.dfs.fabric.microsoft.com/ws"}"#,
        r#"{"type": "glue", "name": "glue"}"#,
        r#"{"type": "hms", "name": "hms", "uris": ["127.0.0.1:9083"]}"#,
    ];

    for raw in cases {
        let catalog: CatalogType = serde_json::from_str(raw).expect("remote catalog should parse");
        let vended_credentials = match catalog {
            CatalogType::IcebergRest {
                vended_credentials, ..
            }
            | CatalogType::Unity {
                vended_credentials, ..
            }
            | CatalogType::OneLake {
                vended_credentials, ..
            }
            | CatalogType::Glue {
                vended_credentials, ..
            }
            | CatalogType::HiveMetastore {
                vended_credentials, ..
            } => vended_credentials,
            CatalogType::Memory { .. } => panic!("unexpected memory catalog"),
        };
        assert!(!vended_credentials, "default should be false: {raw}");
    }
}

#[test]
fn test_remote_catalog_parses_vended_credentials_with_cache_options() {
    let catalog: CatalogType = serde_json::from_str(
        r#"{
            "type": "iceberg_rest",
            "name": "rest",
            "uri": "http://localhost:8181",
            "vended_credentials": true,
            "table_cache_type": "session",
            "table_cache_size": 64,
            "database_cache_ttl_secs": 30
        }"#,
    )
    .expect("remote catalog with vended_credentials and cache options should parse");

    match catalog {
        CatalogType::IcebergRest {
            vended_credentials,
            cache,
            ..
        } => {
            assert!(vended_credentials);
            assert!(matches!(cache.table_cache_type, CacheType::Session));
            assert_eq!(cache.table_cache_size, Some(64));
            assert_eq!(cache.database_cache_ttl_secs, Some(30));
        }
        other => panic!("unexpected catalog type: {other:?}"),
    }
}

#[test]
fn test_remote_catalog_deserializes_from_toml() {
    let catalog: CatalogType = toml::from_str(
        r#"
            type = "iceberg_rest"
            name = "rest"
            uri = "http://localhost:8181"
            vended_credentials = true
            table_cache_type = "session"
        "#,
    )
    .expect("remote catalog should deserialize from TOML");

    match catalog {
        CatalogType::IcebergRest {
            vended_credentials,
            cache,
            ..
        } => {
            assert!(vended_credentials);
            assert!(matches!(cache.table_cache_type, CacheType::Session));
        }
        other => panic!("unexpected catalog type: {other:?}"),
    }
}

#[test]
fn test_remote_catalog_still_rejects_unknown_fields() {
    let error = serde_json::from_str::<CatalogType>(
        r#"{
            "type": "iceberg_rest",
            "name": "rest",
            "uri": "http://localhost:8181",
            "vended_credentials": true,
            "bogus_option": 123
        }"#,
    )
    .unwrap_err();

    assert!(error.to_string().contains("unknown field"));
    assert!(error.to_string().contains("bogus_option"));
}

#[test]
fn test_memory_catalog_rejects_vended_credentials() {
    let error = serde_json::from_str::<CatalogType>(
        r#"{
            "type": "memory",
            "name": "mem",
            "initial_database": ["default"],
            "vended_credentials": true
        }"#,
    )
    .unwrap_err();

    assert!(error.to_string().contains("unknown field"));
    assert!(error.to_string().contains("vended_credentials"));
}

#[test]
fn test_remote_catalog_config_serializes_to_toml_table() {
    let iceberg: CatalogType = serde_json::from_str(
        r#"{
            "type": "iceberg_rest",
            "name": "rest",
            "uri": "http://localhost:8181",
            "vended_credentials": true,
            "table_cache_type": "session",
            "table_cache_size": 16
        }"#,
    )
    .expect("iceberg catalog should deserialize");
    let unity: CatalogType = serde_json::from_str(
        r#"{
            "type": "unity",
            "name": "uc",
            "vended_credentials": true
        }"#,
    )
    .expect("unity catalog should deserialize");
    let onelake: CatalogType = serde_json::from_str(
        r#"{
            "type": "onelake",
            "name": "ol",
            "url": "https://onelake.dfs.fabric.microsoft.com/ws"
        }"#,
    )
    .expect("onelake catalog should deserialize");
    let glue: CatalogType = serde_json::from_str(
        r#"{
            "type": "glue",
            "name": "glue"
        }"#,
    )
    .expect("glue catalog should deserialize");

    let catalog_table =
        toml::Table::try_from(&iceberg).expect("remote catalog should serialize to TOML");
    assert_eq!(
        catalog_table.get("vended_credentials"),
        Some(&toml::Value::Boolean(true))
    );

    let mut config = AppConfig::load().expect("default AppConfig should load");
    config.catalog.list = vec![iceberg, unity, onelake, glue];
    let table = toml::Table::try_from(&config).expect("AppConfig should serialize to TOML");
    assert!(table.contains_key("catalog"));
}

#[test]
fn test_iceberg_rest_oauth_access_token_is_alias_of_bearer_access_token() {
    let from_json: CatalogType = serde_json::from_str(
        r#"{
            "type": "iceberg_rest",
            "name": "rest",
            "uri": "http://localhost:8181",
            "oauth_access_token": "legacy-tok"
        }"#,
    )
    .expect("oauth_access_token alias should deserialize from JSON");

    match &from_json {
        CatalogType::IcebergRest {
            bearer_access_token,
            ..
        } => {
            assert_eq!(
                bearer_access_token
                    .as_ref()
                    .map(ExposeSecret::expose_secret),
                Some("legacy-tok")
            );
        }
        other => panic!("unexpected catalog type: {other:?}"),
    }

    let from_toml: CatalogType = toml::from_str(
        r#"
            type = "iceberg-rest"
            name = "rest"
            uri = "http://localhost:8181"
            oauth_access_token = "legacy-toml-tok"
        "#,
    )
    .expect("oauth_access_token alias should deserialize from TOML");

    match &from_toml {
        CatalogType::IcebergRest {
            bearer_access_token,
            ..
        } => {
            assert_eq!(
                bearer_access_token
                    .as_ref()
                    .map(ExposeSecret::expose_secret),
                Some("legacy-toml-tok")
            );
        }
        other => panic!("unexpected catalog type: {other:?}"),
    }

    let serialized = toml::Table::try_from(&from_toml).expect("should serialize to TOML");
    assert_eq!(
        serialized.get("bearer_access_token"),
        Some(&toml::Value::String("[REDACTED]".to_string()))
    );
    assert!(!serialized.contains_key("oauth_access_token"));

    let duplicate_err = serde_json::from_str::<CatalogType>(
        r#"{
            "type": "iceberg_rest",
            "name": "rest",
            "uri": "http://localhost:8181",
            "bearer_access_token": "tok-a",
            "oauth_access_token": "tok-b"
        }"#,
    )
    .unwrap_err();
    assert!(
        duplicate_err.to_string().contains("duplicate field"),
        "unexpected error: {duplicate_err}"
    );
}

#[test]
fn test_iceberg_rest_oauth_config_deserializes_and_redacts_secret() {
    let catalog: CatalogType = toml::from_str(
        r#"
            type = "iceberg-rest"
            name = "rest"
            uri = "http://localhost:8181/api/catalog"
            oauth_client_id = "my-client"
            oauth_client_secret = "super-secret-value"
            oauth_server_uri = "https://auth.example.com/oauth2/token"
            oauth_scope = "PRINCIPAL_ROLE:ALL"
            oauth_audience = "iceberg-api"
            oauth_resource = "urn:catalog:prod"
        "#,
    )
    .expect("OAuth Iceberg REST config should deserialize from TOML");

    match &catalog {
        CatalogType::IcebergRest { oauth, .. } => {
            assert_eq!(oauth.oauth_client_id.as_deref(), Some("my-client"));
            assert_eq!(
                oauth
                    .oauth_client_secret
                    .as_ref()
                    .map(ExposeSecret::expose_secret),
                Some("super-secret-value")
            );
            assert_eq!(
                oauth.oauth_server_uri.as_deref(),
                Some("https://auth.example.com/oauth2/token")
            );
            assert_eq!(oauth.oauth_scope.as_deref(), Some("PRINCIPAL_ROLE:ALL"));
            assert_eq!(oauth.oauth_audience.as_deref(), Some("iceberg-api"));
            assert_eq!(oauth.oauth_resource.as_deref(), Some("urn:catalog:prod"));
        }
        other => panic!("unexpected catalog type: {other:?}"),
    }

    let serialized = toml::Table::try_from(&catalog).expect("should serialize to TOML");
    assert_eq!(
        serialized.get("oauth_client_secret"),
        Some(&toml::Value::String("[REDACTED]".to_string()))
    );
    let rendered = serialized.to_string();
    assert!(!rendered.contains("super-secret-value"), "{rendered}");

    let with_cache: CatalogType = serde_json::from_str(
        r#"{
            "type": "iceberg_rest",
            "name": "rest",
            "uri": "http://localhost:8181",
            "oauth_client_id": "my-client",
            "oauth_client_secret": "my-secret",
            "table_cache_type": "session",
            "table_cache_size": 32
        }"#,
    )
    .expect("OAuth and cache options should deserialize together");
    match with_cache {
        CatalogType::IcebergRest { oauth, cache, .. } => {
            assert_eq!(oauth.oauth_client_id.as_deref(), Some("my-client"));
            assert!(matches!(cache.table_cache_type, CacheType::Session));
            assert_eq!(cache.table_cache_size, Some(32));
        }
        other => panic!("unexpected catalog type: {other:?}"),
    }

    let unknown_oauth_err = serde_json::from_str::<IcebergRestOAuthConfig>(
        r#"{
            "oauth_client_id": "my-client",
            "bogus_oauth_field": true
        }"#,
    )
    .unwrap_err();
    assert!(unknown_oauth_err.to_string().contains("unknown field"));
    assert!(unknown_oauth_err.to_string().contains("bogus_oauth_field"));

    let unknown_catalog_err = serde_json::from_str::<CatalogType>(
        r#"{
            "type": "iceberg_rest",
            "name": "rest",
            "uri": "http://localhost:8181",
            "oauth_client_id": "my-client",
            "bogus_option": 123
        }"#,
    )
    .unwrap_err();
    assert!(unknown_catalog_err.to_string().contains("unknown field"));
    assert!(unknown_catalog_err.to_string().contains("bogus_option"));

    let secret_only: CatalogType = toml::from_str(
        r#"
            type = "iceberg-rest"
            name = "horizon"
            uri = "https://org-acct.snowflakecomputing.com/polaris/api/catalog"
            warehouse = "ICEBERG_TEST_DB"
            oauth_client_secret = "ver:1-hint:abc:secret-pat"
            oauth_scope = "session:role:DATA_ENGINEER"
            vended_credentials = true
        "#,
    )
    .expect("secret-only OAuth Iceberg REST config should deserialize from TOML");

    match &secret_only {
        CatalogType::IcebergRest {
            oauth,
            warehouse,
            vended_credentials,
            ..
        } => {
            assert_eq!(warehouse.as_deref(), Some("ICEBERG_TEST_DB"));
            assert_eq!(oauth.oauth_client_id, None);
            assert_eq!(
                oauth
                    .oauth_client_secret
                    .as_ref()
                    .map(ExposeSecret::expose_secret),
                Some("ver:1-hint:abc:secret-pat")
            );
            assert_eq!(
                oauth.oauth_scope.as_deref(),
                Some("session:role:DATA_ENGINEER")
            );
            assert!(*vended_credentials);
        }
        other => panic!("unexpected catalog type: {other:?}"),
    }

    let serialized_secret_only =
        toml::Table::try_from(&secret_only).expect("secret-only config should serialize to TOML");
    assert_eq!(
        serialized_secret_only.get("oauth_client_secret"),
        Some(&toml::Value::String("[REDACTED]".to_string()))
    );
    assert!(!serialized_secret_only.contains_key("oauth_client_id"));
    assert!(!serialized_secret_only.to_string().contains("secret-pat"));
}

#[test]
fn test_iceberg_rest_custom_headers_parse_and_redact() {
    let catalog: CatalogType = toml::from_str(
        r#"
            type = "iceberg-rest"
            name = "polaris"
            uri = "http://localhost:8181/api/catalog"
            warehouse = "prod"
            [headers]
            Polaris-Realm = "REALM_B"
            X-Api-Key = "super-secret-api-key"
        "#,
    )
    .expect("Iceberg REST config with custom headers should parse from TOML");

    match &catalog {
        CatalogType::IcebergRest { headers, .. } => {
            assert_eq!(
                headers
                    .get("Polaris-Realm")
                    .map(ExposeSecret::expose_secret),
                Some("REALM_B")
            );
            assert_eq!(
                headers.get("X-Api-Key").map(ExposeSecret::expose_secret),
                Some("super-secret-api-key")
            );
        }
        other => panic!("unexpected catalog type: {other:?}"),
    }

    let serialized =
        toml::Table::try_from(&catalog).expect("config with custom headers should serialize");
    let rendered = serialized.to_string();
    assert!(!rendered.contains("super-secret-api-key"), "{rendered}");
    assert!(!rendered.contains("REALM_B"), "{rendered}");
    assert!(rendered.contains("Polaris-Realm"), "{rendered}");
    assert!(rendered.contains("[REDACTED]"), "{rendered}");
}

#[test]
fn test_iceberg_rest_page_size_parses() {
    let catalog: CatalogType = toml::from_str(
        r#"
            type = "iceberg-rest"
            name = "polaris"
            uri = "http://localhost:8181/api/catalog"
            rest_page_size = 50
        "#,
    )
    .expect("Iceberg REST config with rest_page_size should parse from TOML");

    match catalog {
        CatalogType::IcebergRest { rest_page_size, .. } => {
            assert_eq!(rest_page_size, Some(50));
        }
        other => panic!("unexpected catalog type: {other:?}"),
    }
}

#[test]
fn unity_auth_is_per_catalog_and_redacts_secrets() {
    let catalog: CatalogType = toml::from_str(
        r#"
        type = "unity"
        name = "first"
        client_id = "application"
        client_secret = "private-value"
        authority_id = "tenant"
        authority_host = "https://login.example.org"
        table_cache_type = "session"
    "#,
    )
    .unwrap();
    let CatalogType::Unity { auth, cache, .. } = &catalog else {
        panic!()
    };
    assert!(matches!(cache.table_cache_type, CacheType::Session));
    assert_eq!(auth.client_id.as_deref(), Some("application"));
    assert_eq!(auth.authority_id.as_deref(), Some("tenant"));
    assert_eq!(
        auth.client_secret.as_ref().unwrap().expose_secret(),
        "private-value"
    );
    assert_eq!(
        serde_json::to_value(&catalog).unwrap()["client_secret"],
        "[REDACTED]"
    );
    assert!(!format!("{catalog:?}").contains("private-value"));
    assert!(
        serde_json::from_str::<CatalogType>(
            r#"{"type":"unity","name":"uc","client_secert":"typo"}"#
        )
        .is_err()
    );
}
