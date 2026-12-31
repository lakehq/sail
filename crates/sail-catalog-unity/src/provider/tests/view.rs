// SPDX-License-Identifier: Apache-2.0

use sail_catalog::provider::{CreateViewColumnOptions, CreateViewOptions};
use sail_common_datafusion::catalog::ViewResolutionContext;
use serde_json::json;
use wiremock::matchers::{body_partial_json, query_param_is_missing};

use super::*;

fn id_column() -> CreateViewColumnOptions {
    CreateViewColumnOptions {
        type_metadata: vec![],
        query_name: None,
        name: "id".into(),
        data_type: DataType::Int32,
        nullable: false,
        comment: None,
    }
}

#[tokio::test]
async fn view_replacement_updates_in_place_and_preserves_the_creation_context() {
    let server = MockServer::start().await;
    let provider = mock_provider(&server, "main");
    let ns = Namespace::try_from(vec!["default"]).unwrap();
    let mut view = json!({"table_type":"VIEW", "name":"v", "view_definition":"SELECT 1", "table_id":"v-id", "comment":"old"});
    Mock::given(method("GET"))
        .and(path_regex("^/tables/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&view))
        .expect(1)
        .mount(&server)
        .await;
    let properties = json!({
        "view.catalogAndNamespace.numParts":"2", "view.catalogAndNamespace.part.0":"main",
        "view.catalogAndNamespace.part.1":"source", "team":"analytics"
    });
    view["view_definition"] = json!("SELECT id FROM t");
    view["properties"] = properties.clone();
    view["comment"] = json!("");
    Mock::given(method("PATCH"))
        .and(path_regex("^/tables/"))
        .and(body_partial_json(json!({
            "view_definition":"SELECT id FROM t", "properties": properties, "comment":"",
            "columns":[{"name":"id","type_name":"INT","nullable":false,"position":0}]
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(&view))
        .expect(1)
        .mount(&server)
        .await;
    let context = ViewResolutionContext::new("test".into(), vec!["source".into()]);
    let status = provider
        .create_view(
            &ns,
            "v",
            CreateViewOptions {
                columns: vec![id_column()],
                definition: "SELECT id FROM t".into(),
                resolution_context: Some(context),
                comment: None,
                properties: vec![("team".into(), "analytics".into())],
                replace: true,
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(status.catalog_metadata_value("table_id"), Some("v-id"));
    let TableKind::View {
        resolution_context,
        definition,
        properties,
        comment,
        ..
    } = status.kind
    else {
        unreachable!()
    };
    assert_eq!(
        resolution_context,
        Some(ViewResolutionContext {
            catalog: "test".into(),
            namespace: vec!["main".into(), "source".into()],
            schema_catalog: Some("main".into()),
            sql_configs: Default::default(),
            schema_mode: None,
            query_column_names: vec![],
        })
    );
    assert_eq!(definition, "SELECT id FROM t");
    assert_eq!(properties, [("team".into(), "analytics".into())]);
    assert_eq!(comment, None);
    assert_eq!(
        received_targets(&server).await,
        ["GET /tables/main.default.v", "PATCH /tables/main.default.v"]
    );
}

#[tokio::test]
async fn listings_filter_each_page_without_stopping_at_an_empty_page() {
    let server = MockServer::start().await;
    let provider = mock_provider(&server, "main");
    let ns = Namespace::try_from(vec!["default"]).unwrap();
    Mock::given(method("GET"))
        .and(path("/tables"))
        .and(query_param_is_missing("page_token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "tables":[{"name":"first","table_type":"VIEW"}],"next_page_token":"more"
        })))
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/tables"))
        .and(query_param("page_token", "more"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "tables":[{"name":"t","table_type":"EXTERNAL"},{"name":"second","table_type":"VIEW"}]
        })))
        .expect(2)
        .mount(&server)
        .await;
    let tables = provider.list_tables(&ns).await.unwrap();
    let views = provider.list_views(&ns).await.unwrap();
    assert_eq!(
        tables.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
        ["t"]
    );
    assert_eq!(
        views.iter().map(|v| v.name.as_str()).collect::<Vec<_>>(),
        ["first", "second"]
    );
}

#[tokio::test]
async fn rename_view_only_patches_a_view_in_the_same_schema() {
    let server = MockServer::start().await;
    let provider = mock_provider(&server, "main");
    let ns = Namespace::try_from(vec!["default"]).unwrap();
    let other = Namespace::try_from(vec!["other"]).unwrap();
    assert!(matches!(
        provider.rename_view(&ns, "v", &other, "next").await,
        Err(CatalogError::NotSupported(_))
    ));
    Mock::given(method("GET"))
        .and(path_regex("^/tables/"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"name":"v","table_type":"VIEW"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("PATCH"))
        .and(path_regex("^/tables/"))
        .and(wiremock::matchers::body_json(json!({"new_name":"next"})))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"name":"next","table_type":"VIEW"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    provider.rename_view(&ns, "v", &ns, "next").await.unwrap();
    assert_eq!(
        received_targets(&server).await,
        ["GET /tables/main.default.v", "PATCH /tables/main.default.v"]
    );
}

#[tokio::test]
async fn non_sql_views_are_listed_but_never_mutated_as_tables_or_sql_views() {
    use sail_catalog::provider::DropViewOptions;

    for ty in ["METRIC_VIEW", "MATERIALIZED_VIEW"] {
        let server = MockServer::start().await;
        let provider = mock_provider(&server, "main");
        let ns = Namespace::try_from(vec!["default"]).unwrap();
        let info = json!({"name":"v","table_type":ty});
        Mock::given(method("GET"))
            .and(path("/tables"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"tables":[info]})))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path_regex("^/tables/"))
            .respond_with(ResponseTemplate::new(200).set_body_json(info))
            .mount(&server)
            .await;
        assert!(provider.list_tables(&ns).await.unwrap().is_empty());
        let views = provider.list_views(&ns).await.unwrap();
        assert_eq!(views.len(), 1);
        assert!(matches!(views[0].kind, TableKind::View { .. }));
        assert_eq!(views[0].catalog_metadata_value("table_type"), Some(ty));
        assert!(matches!(
            provider.get_view(&ns, "v").await,
            Err(CatalogError::NotSupported(_))
        ));
        provider
            .drop_table(
                &ns,
                "v",
                DropTableOptions {
                    if_exists: true,
                    purge: false,
                },
            )
            .await
            .unwrap();
        provider
            .drop_view(&ns, "v", DropViewOptions { if_exists: true })
            .await
            .unwrap();
        assert!(
            received_targets(&server)
                .await
                .iter()
                .all(|r| r.starts_with("GET "))
        );
    }
}

#[tokio::test]
async fn malformed_creation_context_only_fails_when_loading_that_view() {
    let server = MockServer::start().await;
    let provider = mock_provider(&server, "main");
    let ns = Namespace::try_from(vec!["default"]).unwrap();
    let bad = json!({"name":"bad","table_type":"VIEW","view_definition":"SELECT 1",
        "properties":{"view.catalogAndNamespace.numParts":"2"}});
    Mock::given(method("GET"))
        .and(path("/tables"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"tables":[bad, {"name":"ok","table_type":"VIEW"}]})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path_regex("^/tables/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(bad))
        .mount(&server)
        .await;
    let views = provider.list_views(&ns).await.unwrap();
    assert_eq!(
        views.iter().map(|v| v.name.as_str()).collect::<Vec<_>>(),
        ["bad", "ok"]
    );
    assert!(matches!(
        provider.get_view(&ns, "bad").await,
        Err(CatalogError::InvalidArgument(_))
    ));
}

#[tokio::test]
async fn metadata_only_patch_preserves_dependencies_unless_the_namespace_changes() {
    for schema in ["default", "other"] {
        let server = MockServer::start().await;
        let provider = mock_provider(&server, "main");
        let ns = Namespace::try_from(vec!["default"]).unwrap();
        let view = json!({"name":"v","table_type":"VIEW","view_definition":"SELECT id FROM t",
            "columns":[{"name":"id","nullable":false,"type_name":"INT","type_text":"int",
                "type_json":json!({"name":"id","type":"integer","nullable":false,"metadata":{}}).to_string()}],
            "view_dependencies":{"dependencies":[{"table":{"table_full_name":"main.default.t"}}]},
            "properties":{"view.catalogAndNamespace.numParts":"2",
                "view.catalogAndNamespace.part.0":"main","view.catalogAndNamespace.part.1":"default"}});
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_json(&view))
            .mount(&server)
            .await;
        Mock::given(method("PATCH"))
            .respond_with(ResponseTemplate::new(200).set_body_json(view))
            .expect(1)
            .mount(&server)
            .await;
        provider
            .create_view(
                &ns,
                "v",
                CreateViewOptions {
                    definition: "SELECT id FROM t ".into(),
                    columns: vec![id_column()],
                    replace: true,
                    if_not_exists: false,
                    comment: Some("updated".into()),
                    properties: vec![],
                    resolution_context: Some(ViewResolutionContext::new(
                        "test".into(),
                        vec![schema.into()],
                    )),
                },
            )
            .await
            .unwrap();
        let requests = server.received_requests().await.unwrap();
        let patch: serde_json::Value = requests[1].body_json().unwrap();
        assert_eq!(patch["comment"], "updated");
        assert_eq!(patch.get("view_definition").is_some(), schema != "default");
        assert_eq!(patch.get("columns").is_some(), schema != "default");
        assert!(patch.get("view_dependencies").is_none());
    }
}

#[tokio::test]
async fn uncertain_view_mutations_report_unknown_commit_state_without_replay() {
    use sail_catalog::provider::DropViewOptions;

    let server = MockServer::start().await;
    let provider = mock_provider(&server, "main");
    let ns = Namespace::try_from(vec!["default"]).unwrap();
    Mock::given(method("GET"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"name":"v","table_type":"VIEW"})),
        )
        .mount(&server)
        .await;
    for verb in ["PATCH", "DELETE"] {
        Mock::given(method(verb))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&server)
            .await;
    }
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
        .expect(1)
        .mount(&server)
        .await;
    let options = CreateViewOptions {
        definition: "SELECT 1 AS id".into(),
        columns: vec![id_column()],
        replace: false,
        if_not_exists: false,
        comment: None,
        properties: vec![],
        resolution_context: None,
    };
    assert!(matches!(
        provider.create_view(&ns, "v", options).await,
        Err(CatalogError::CommitStateUnknown(_))
    ));
    assert!(matches!(
        provider.rename_view(&ns, "v", &ns, "next").await,
        Err(CatalogError::CommitStateUnknown(_))
    ));
    assert!(matches!(
        provider
            .drop_view(&ns, "v", DropViewOptions { if_exists: false })
            .await,
        Err(CatalogError::CommitStateUnknown(_))
    ));
}

#[tokio::test]
async fn view_schema_mode_and_sql_settings_are_internal_and_available_for_planning() {
    for mode in ["COMPENSATION", "EVOLUTION", "TYPE EVOLUTION", "BINDING"] {
        let server = MockServer::start().await;
        let provider = mock_provider(&server, "main");
        let ns = Namespace::try_from(vec!["default"]).unwrap();
        let view = json!({"name":"v","table_type":"VIEW","view_definition":"SELECT 1",
            "properties":{"view.schemaMode":mode, "view.sqlConfig.spark.sql.caseSensitive":"true"}});
        Mock::given(method("GET"))
            .and(path("/tables"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"tables":[view]})))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path_regex("^/tables/"))
            .respond_with(ResponseTemplate::new(200).set_body_json(view))
            .mount(&server)
            .await;
        assert_eq!(provider.list_views(&ns).await.unwrap().len(), 1);
        let status = provider.get_view(&ns, "v").await;
        let TableKind::View {
            resolution_context,
            properties,
            ..
        } = status.unwrap().kind
        else {
            unreachable!()
        };
        assert!(properties.is_empty());
        let context = resolution_context.unwrap();
        assert_eq!(context.sql_configs["spark.sql.caseSensitive"], "true");
        assert_eq!(context.schema_mode.as_deref(), Some(mode));
    }
}

#[tokio::test]
async fn replacing_identical_sql_uses_the_new_schema_mode_and_settings() {
    let server = MockServer::start().await;
    let provider = mock_provider(&server, "main");
    let ns = Namespace::try_from(vec!["default"]).unwrap();
    let mut view = json!({
        "name":"v", "table_type":"VIEW", "view_definition":"SELECT 1 AS id",
        "properties":{"view.schemaMode":"BINDING", "view.sqlConfig.spark.sql.caseSensitive":"false",
                      "view.sqlConfig.spark.sql.shuffle.partitions":"8"}
    });
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&view))
        .mount(&server)
        .await;
    view["properties"] = json!({"view.sqlConfig.spark.sql.caseSensitive":"false"});
    Mock::given(method("PATCH"))
        .respond_with(ResponseTemplate::new(200).set_body_json(view))
        .expect(1)
        .mount(&server)
        .await;
    let mut context = ViewResolutionContext::new("test".into(), vec!["default".into()]);
    context
        .sql_configs
        .insert("spark.sql.caseSensitive".into(), "false".into());
    let options = CreateViewOptions {
        definition: "SELECT 1 AS id".into(),
        columns: vec![CreateViewColumnOptions {
            type_metadata: vec![],
            name: "id".into(),
            query_name: Some("id".into()),
            data_type: DataType::Int32,
            nullable: false,
            comment: None,
        }],
        resolution_context: Some(context),
        replace: true,
        if_not_exists: false,
        comment: Some("updated".into()),
        properties: vec![],
    };
    provider.create_view(&ns, "v", options).await.unwrap();
    let requests = server.received_requests().await.unwrap();
    let patch: serde_json::Value = requests[1].body_json().unwrap();
    assert!(patch.get("view_definition").is_none());
    let properties = &patch["properties"];
    assert!(properties.get("view.schemaMode").is_none());
    assert!(
        properties
            .get("view.sqlConfig.spark.sql.shuffle.partitions")
            .is_none()
    );
    assert_eq!(
        properties["view.sqlConfig.spark.sql.caseSensitive"],
        "false"
    );
    assert_eq!(properties["view.query.out.col.0"], "id");
}

#[tokio::test]
async fn unsupported_view_column_does_not_signal_missing_view_support() {
    let server = MockServer::start().await;
    let provider = mock_provider(&server, "main");
    let ns = Namespace::try_from(vec!["default"]).unwrap();
    let view = json!({
        "table_type":"VIEW", "name":"v", "view_definition":"SELECT geo FROM t",
        "columns":[{"name":"geo","type_name":"GEOGRAPHY","type_text":"geography","nullable":true}]
    });
    Mock::given(method("GET"))
        .and(path("/tables"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"tables":[view]})))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path_regex("^/tables/"))
        .respond_with(ResponseTemplate::new(200).set_body_json(view))
        .mount(&server)
        .await;
    assert_eq!(provider.list_views(&ns).await.unwrap()[0].name, "v");
    let error = provider.get_view(&ns, "v").await.unwrap_err();
    assert!(
        matches!(&error, CatalogError::UnsupportedCapability(reason) if reason.contains("GEOGRAPHY")),
        "{error}"
    );
}

#[tokio::test]
async fn native_replacement_clears_stale_query_names_and_user_properties() {
    let server = MockServer::start().await;
    let provider = mock_provider(&server, "main");
    let ns = Namespace::try_from(vec!["default"]).unwrap();
    let previous = json!({
        "name":"v","table_type":"VIEW","view_definition":"SELECT 1 AS a",
        "properties":{"view.query.out.numCols":"1","view.query.out.col.0":"a","team":"old"}
    });
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(previous))
        .mount(&server)
        .await;
    let updated = json!({
        "name":"v","table_type":"VIEW","view_definition":"SELECT 2 AS b",
        "columns":[{"name":"b","type_name":"INT"}],
        "properties":{"view.query.out.numCols":"0"}
    });
    Mock::given(method("PATCH"))
        .respond_with(ResponseTemplate::new(200).set_body_json(updated))
        .expect(1)
        .mount(&server)
        .await;
    let options = CreateViewOptions {
        definition: "SELECT 2 AS b".into(),
        columns: vec![CreateViewColumnOptions {
            type_metadata: vec![],
            name: "b".into(),
            query_name: None,
            data_type: DataType::Int32,
            nullable: false,
            comment: None,
        }],
        resolution_context: None,
        replace: true,
        if_not_exists: false,
        comment: None,
        properties: vec![],
    };
    let status = provider.create_view(&ns, "v", options).await.unwrap();
    let requests = server.received_requests().await.unwrap();
    let patch: serde_json::Value = requests[1].body_json().unwrap();
    assert_eq!(patch["properties"], json!({"view.query.out.numCols":"0"}));
    let TableKind::View {
        resolution_context,
        properties,
        ..
    } = status.kind
    else {
        unreachable!()
    };
    assert!(properties.is_empty());
    assert_eq!(resolution_context.unwrap().query_column_names, ["b"]);
}

#[tokio::test]
async fn native_replacement_reuses_query_names_only_for_unchanged_output_names() {
    let server = MockServer::start().await;
    let provider = mock_provider(&server, "main");
    let ns = Namespace::try_from(vec!["default"]).unwrap();
    let view = json!({
        "name":"v","table_type":"VIEW","view_definition":"SELECT * FROM src",
        "columns":[{"name":"a","type_name":"INT"}],
        "properties":{"view.query.out.numCols":"1","view.query.out.col.0":"original",
                      "view.catalogAndNamespace.numParts":"2",
                      "view.catalogAndNamespace.part.0":"main",
                      "view.catalogAndNamespace.part.1":"source",
                      "sail.view.defaultCatalog":"other",
                      "view.sqlConfig.spark.sql.ansi.enabled":"true"}
    });
    for verb in ["GET", "PATCH"] {
        Mock::given(method(verb))
            .respond_with(ResponseTemplate::new(200).set_body_json(&view))
            .expect(3)
            .mount(&server)
            .await;
    }
    for names in [&["a"][..], &["b"], &["a", "b"]] {
        let options = CreateViewOptions {
            definition: "SELECT * FROM src".into(),
            columns: names
                .iter()
                .map(|name| CreateViewColumnOptions {
                    name: (*name).into(),
                    query_name: None,
                    type_metadata: vec![],
                    data_type: DataType::Int32,
                    nullable: false,
                    comment: None,
                })
                .collect(),
            resolution_context: None,
            replace: true,
            if_not_exists: false,
            comment: None,
            properties: vec![],
        };
        provider.create_view(&ns, "v", options).await.unwrap();
        let requests = server.received_requests().await.unwrap();
        let patch: serde_json::Value = requests.last().unwrap().body_json().unwrap();
        assert!(patch.get("view_definition").is_none());
        let props = &patch["properties"];
        assert_eq!(props["view.catalogAndNamespace.part.1"], "source");
        assert_eq!(props["sail.view.defaultCatalog"], "other");
        assert_eq!(props["view.sqlConfig.spark.sql.ansi.enabled"], "true");
        if names == ["a"] {
            assert_eq!(props["view.query.out.col.0"], "original");
        } else {
            assert!(props.get("view.query.out.numCols").is_none());
            assert!(props.get("view.query.out.col.0").is_none());
        }
    }
}
