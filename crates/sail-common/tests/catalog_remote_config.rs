// SPDX-License-Identifier: Apache-2.0

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use sail_common::config::{AppConfig, CacheType, CatalogType};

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
