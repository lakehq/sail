// SPDX-License-Identifier: Apache-2.0

mod catalog_managed;

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};

use super::{
    effective_catalog_commit_end_version, next_catalog_commit_start_version,
    refresh_catalog_delta_schema,
};
use crate::schema::attach_column_mapping_metadata;

#[test]
fn catalog_schema_refresh_appends_snapshot_fields_without_replacing_existing_types() {
    let catalog_timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
    let snapshot_timestamp = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let catalog_schema = Schema::new(vec![Field::new(
        "event_time",
        catalog_timestamp.clone(),
        true,
    )]);
    let snapshot_schema = Schema::new(vec![
        Field::new("event_time", snapshot_timestamp, true),
        Field::new("extra", DataType::Int32, true),
    ]);

    let refreshed = refresh_catalog_delta_schema(catalog_schema, &snapshot_schema);

    assert_eq!(refreshed.fields().len(), 2);
    assert_eq!(refreshed.field(0).data_type(), &catalog_timestamp);
    assert_eq!(refreshed.field(1).name(), "extra");
}

#[test]
fn catalog_schema_refresh_uses_snapshot_nullability_recursively() {
    let schema = |nullable, timestamp: DataType, source: &str| {
        let metadata = HashMap::from([("source".to_string(), source.to_string())]);
        let field =
            |name, data_type| Field::new(name, data_type, nullable).with_metadata(metadata.clone());
        let element = Arc::new(field("element", timestamp));
        let nested = DataType::Struct(vec![field("items", DataType::List(element.clone()))].into());
        Schema::new_with_metadata(
            vec![
                field("scalar", DataType::Int32),
                field("payload", nested.clone()),
                field(
                    "list",
                    DataType::List(Arc::new(field("element", nested.clone()))),
                ),
                field("large_list", DataType::LargeList(element.clone())),
                field("fixed_list", DataType::FixedSizeList(element, 2)),
                field(
                    "map",
                    DataType::Map(
                        Arc::new(Field::new(
                            "entries",
                            DataType::Struct(
                                vec![
                                    field("key", DataType::Utf8).with_nullable(false),
                                    field("value", nested),
                                ]
                                .into(),
                            ),
                            false,
                        )),
                        false,
                    ),
                ),
            ],
            metadata,
        )
    };
    let catalog_timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
    let snapshot_timestamp = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    for nullable in [false, true] {
        let catalog = schema(!nullable, catalog_timestamp.clone(), "catalog");
        let snapshot = schema(nullable, snapshot_timestamp.clone(), "snapshot");
        let expected = schema(nullable, catalog_timestamp.clone(), "catalog");

        assert_eq!(refresh_catalog_delta_schema(catalog, &snapshot), expected);
    }
}

#[test]
fn catalog_schema_refresh_appends_nested_snapshot_fields() {
    let catalog_timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
    let snapshot_timestamp = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let catalog_schema = Schema::new(vec![Field::new(
        "payload",
        DataType::Struct(vec![Field::new("event_time", catalog_timestamp.clone(), true)].into()),
        true,
    )]);
    let snapshot_schema = Schema::new(vec![Field::new(
        "payload",
        DataType::Struct(
            vec![
                Field::new("event_time", snapshot_timestamp, true),
                Field::new("extra", DataType::Int32, true),
            ]
            .into(),
        ),
        true,
    )]);

    let refreshed = refresh_catalog_delta_schema(catalog_schema, &snapshot_schema);
    assert_eq!(
        refreshed.field(0).data_type(),
        &DataType::Struct(
            vec![
                Field::new("event_time", catalog_timestamp, true),
                Field::new("extra", DataType::Int32, true),
            ]
            .into()
        )
    );
}

#[test]
fn catalog_schema_refresh_canonicalizes_mapped_fields() {
    let mapped = |name: &str, physical: &str, id: u32, data_type: DataType| {
        Field::new(name, data_type, true).with_metadata(HashMap::from([
            ("delta.columnMapping.id".to_string(), id.to_string()),
            (
                "delta.columnMapping.physicalName".to_string(),
                physical.to_string(),
            ),
        ]))
    };
    let snapshot_schema = Schema::new(vec![
        mapped("EventID", "col-id", 1, DataType::Int32),
        mapped(
            "Payload",
            "col-payload",
            2,
            DataType::Struct(vec![mapped("Amount", "col-amount", 3, DataType::Int32)].into()),
        ),
    ]);
    let catalog_schema = Schema::new(vec![
        Field::new("eventid", DataType::Int32, true),
        Field::new(
            "payload",
            DataType::Struct(vec![Field::new("amount", DataType::Int32, true)].into()),
            true,
        ),
    ]);

    let refreshed = refresh_catalog_delta_schema(catalog_schema, &snapshot_schema);
    let refreshed = attach_column_mapping_metadata(&refreshed, &snapshot_schema);

    assert_eq!(refreshed, snapshot_schema);
}

#[test]
fn catalog_schema_refresh_uses_snapshot_map_entry_names() {
    let catalog_map = DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("keys", DataType::Utf8, false),
                    Field::new("values", DataType::Utf8, true),
                ]
                .into(),
            ),
            false,
        )),
        false,
    );
    let snapshot_map = DataType::Map(
        Arc::new(Field::new(
            "key_value",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Utf8, false),
                    Field::new("value", DataType::Utf8, true),
                ]
                .into(),
            ),
            false,
        )),
        false,
    );
    let catalog_schema = Schema::new(vec![Field::new("properties", catalog_map, true)]);
    let snapshot_schema = Schema::new(vec![Field::new("properties", snapshot_map.clone(), true)]);

    let refreshed = refresh_catalog_delta_schema(catalog_schema, &snapshot_schema);

    assert_eq!(refreshed.fields().len(), 1);
    assert_eq!(refreshed.field(0).data_type(), &snapshot_map);
}

#[test]
fn catalog_schema_refresh_keeps_catalog_map_value_types() {
    let catalog_timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
    let snapshot_timestamp = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let map_type = |entries: &str, key: &str, value: &str, value_type: DataType| {
        DataType::Map(
            Arc::new(Field::new(
                entries,
                DataType::Struct(
                    vec![
                        Field::new(key, DataType::Utf8, false),
                        Field::new(value, value_type, true),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        )
    };
    let catalog_schema = Schema::new(vec![Field::new(
        "events",
        map_type("entries", "keys", "values", catalog_timestamp.clone()),
        true,
    )]);
    let snapshot_schema = Schema::new(vec![Field::new(
        "events",
        map_type("key_value", "key", "value", snapshot_timestamp),
        true,
    )]);

    let refreshed = refresh_catalog_delta_schema(catalog_schema, &snapshot_schema);

    assert_eq!(
        refreshed.field(0).data_type(),
        &map_type("key_value", "key", "value", catalog_timestamp)
    );
}

#[test]
fn effective_catalog_commit_end_version_caps_requested_version() {
    assert_eq!(effective_catalog_commit_end_version(10, None), Some(10));
    assert_eq!(effective_catalog_commit_end_version(10, Some(7)), Some(7));
    assert_eq!(effective_catalog_commit_end_version(3, Some(7)), Some(3));
    assert_eq!(effective_catalog_commit_end_version(0, None), None);
    assert_eq!(effective_catalog_commit_end_version(-1, None), None);
}

#[test]
fn next_catalog_commit_start_version_advances_from_page_max() {
    assert!(matches!(
        next_catalog_commit_start_version(1, 10, [5, 1, 3]),
        Ok(Some(6))
    ));
    assert!(matches!(
        next_catalog_commit_start_version(6, 10, [10, 8, 6]),
        Ok(None)
    ));
    assert!(matches!(
        next_catalog_commit_start_version(6, 10, []),
        Ok(None)
    ));
}

#[test]
fn next_catalog_commit_start_version_rejects_non_progressing_page() {
    let result = next_catalog_commit_start_version(6, 10, [1, 5]);
    assert!(result.is_err());
    let error = result.err().map(|error| error.to_string());
    assert!(matches!(
        error.as_deref(),
        Some(message) if message.contains("before requested start version 6")
    ));
}
