// SPDX-License-Identifier: Apache-2.0

#![expect(clippy::expect_used)]

use object_store::ObjectStoreExt;

use super::*;
use crate::procedure::descriptor::IcebergProcedureType;
use crate::procedure::rewrite_manifests::tests::{entry, rewrite_fixture};
use crate::spec::FormatVersion;

fn operation() -> ExpireSnapshots {
    ExpireSnapshots {
        now_ms: 1000,
        older_than_ms: Some(500),
        retain_last: None,
        snapshot_ids: HashSet::new(),
        clean_metadata: false,
        concurrency: 2,
    }
}

async fn fixture() -> (StoreContext, Url, TableMetadata) {
    let (store, url, mut metadata, _) = rewrite_fixture(
        FormatVersion::V3,
        vec![(0, vec![entry(1, FormatVersion::V3)])],
        false,
    )
    .await;
    let mut second = metadata.snapshots[0].clone();
    second.snapshot_id = 20;
    second.parent_snapshot_id = Some(10);
    second.timestamp_ms = 500;
    second.manifest_list = "metadata/new-list.avro".into();
    let bytes = store
        .prefixed
        .get(&Path::from("metadata/list.avro"))
        .await
        .expect("list")
        .bytes()
        .await
        .expect("bytes");
    store
        .prefixed
        .put(&Path::from("metadata/new-list.avro"), bytes.into())
        .await
        .expect("new list");
    metadata.snapshots.push(second);
    metadata.current_snapshot_id = Some(20);
    (store, url, metadata)
}

#[tokio::test]
async fn preparation_reads_each_physical_manifest_once_and_preserves_retained_specs() {
    use crate::io::test_store::TestStore;
    use crate::spec::{ManifestListWriteContext, ManifestListWriter};

    for shared_list in [false, true] {
        for noop in [false, true] {
            let (store, url, mut metadata, descriptors) = rewrite_fixture(
                FormatVersion::V3,
                vec![
                    (2, vec![entry(1, FormatVersion::V3)]),
                    (1, vec![entry(2, FormatVersion::V3)]),
                    (3, vec![entry(3, FormatVersion::V3)]),
                ],
                false,
            )
            .await;
            for (name, range, id) in [
                ("metadata/list.avro", 0..2, 10),
                ("metadata/new-list.avro", 1..3, 20),
            ] {
                let mut writer = ManifestListWriter::new();
                for descriptor in &descriptors[range] {
                    writer.append(descriptor.clone());
                }
                let bytes = writer
                    .to_bytes_with_context(ManifestListWriteContext {
                        version: FormatVersion::V3,
                        snapshot_id: id,
                        parent_snapshot_id: None,
                        sequence_number: 0,
                        first_row_id: None,
                    })
                    .expect("list");
                store
                    .prefixed
                    .put(&Path::from(name), bytes.into())
                    .await
                    .expect("write list");
            }
            let mut retained = metadata.snapshots[0].clone();
            retained.snapshot_id = 20;
            retained.timestamp_ms = 500;
            retained.parent_snapshot_id = Some(10);
            if !shared_list {
                retained.manifest_list = "metadata/new-list.avro".into();
            }
            // Metadata order must not determine which paths become candidates.
            metadata.snapshots.insert(0, retained);
            metadata.current_snapshot_id = Some(20);
            let counted = Arc::new(TestStore::new(store.base));
            let store = StoreContext::new(counted.clone(), &url).expect("counted store");
            let mut op = operation();
            op.clean_metadata = true;
            if noop {
                op.older_than_ms = Some(0);
            }
            let prepared = op
                .prepare(&TaskContext::default(), &store, &url, &metadata)
                .await
                .expect("prepare");
            let mut expected = HashMap::from([
                ("table/metadata/list.avro".to_string(), 1),
                ("table/metadata/input-0.avro".to_string(), 1),
                ("table/metadata/input-1.avro".to_string(), 1),
            ]);
            if !shared_list {
                expected.insert("table/metadata/new-list.avro".into(), 1);
                expected.insert("table/metadata/input-2.avro".into(), 1);
            }
            assert_eq!(*counted.gets.lock().expect("counts"), expected);
            let candidates = &prepared.expiration.candidates;
            assert_eq!(candidates.paths.len(), if noop { 0 } else { 5 });
            if !noop {
                for (raw, kind) in [
                    ("metadata/list.avro", 4),
                    ("metadata/input-0.avro", 3),
                    ("metadata/input-1.avro", 3),
                    ("data/1.parquet", 0),
                    ("data/2.parquet", 0),
                ] {
                    let path = checked_path(&store, &url, raw).expect("path");
                    let candidate = candidates
                        .paths
                        .get(&path.into())
                        .expect("candidate including shared file");
                    assert_eq!(candidate.kind, kind);
                    assert!(candidate.selected);
                }
            }
            let removed_specs: Vec<_> = prepared
                .updates
                .iter()
                .filter_map(|update| {
                    if let TableUpdate::RemovePartitionSpecs { spec_ids } = update {
                        Some(spec_ids.clone())
                    } else {
                        None
                    }
                })
                .flatten()
                .collect();
            assert_eq!(
                removed_specs,
                if shared_list {
                    vec![3]
                } else if noop {
                    vec![]
                } else {
                    vec![2]
                }
            );

            // The post-publication scan is independent, not satisfied by preparation's cache.
            let mut current = metadata;
            if !noop {
                current.snapshots.retain(|s| s.snapshot_id == 20);
            }
            counted.gets.lock().expect("counts").clear();
            prepared
                .expiration
                .finish(
                    &TaskContext::default(),
                    &store,
                    &url,
                    Ok(current),
                    IcebergProcedureType::ExpireSnapshots
                        .descriptor()
                        .expect("descriptor")
                        .schema(),
                )
                .await
                .expect("finish");
            if !noop && !shared_list {
                expected.remove("table/metadata/list.avro");
                expected.remove("table/metadata/input-0.avro");
            }
            assert_eq!(*counted.gets.lock().expect("counts"), expected);
            assert!(
                !counted
                    .deletes
                    .lock()
                    .expect("deletes")
                    .contains(&Path::from("table/data/2.parquet"))
            );
        }
    }
}

#[tokio::test]
async fn refreshed_gc_property_controls_cleanup_before_any_inventory_reads() {
    use crate::io::test_store::TestStore;

    for (value, enabled) in [
        (None, true),
        (Some("true"), true),
        (Some("TrUe"), true),
        (Some("false"), false),
        (Some("FALSE"), false),
        (Some(""), false),
        (Some("yes"), false),
        (Some(" true "), false),
    ] {
        let (store, url, mut metadata) = fixture().await;
        metadata
            .properties
            .insert("gc.enabled".into(), "true".into());
        let counted = Arc::new(TestStore::new(store.base));
        let store = StoreContext::new(counted.clone(), &url).expect("counted store");
        let mut prepared = operation()
            .prepare(&TaskContext::default(), &store, &url, &metadata)
            .await
            .expect("prepare with GC enabled");
        // Exercise every cleanup counter, including delete and statistics files.
        let mut paths = vec![];
        for kind in 0..6 {
            let path = Path::from(format!("table/candidate-{kind}"));
            store
                .base
                .put(&path, "candidate".into())
                .await
                .expect("put");
            prepared.expiration.candidates.paths.insert(
                path.clone().into(),
                InventoryEntry {
                    kind,
                    selected: true,
                },
            );
            paths.push(path);
        }
        metadata.snapshots.retain(|s| s.snapshot_id == 20);
        match value {
            Some(value) => {
                metadata
                    .properties
                    .insert("gc.enabled".into(), value.into());
            }
            None => {
                metadata.properties.remove("gc.enabled");
            }
        }
        counted.gets.lock().expect("gets").clear();
        if !enabled {
            assert!(
                operation()
                    .prepare(&TaskContext::default(), &store, &url, &metadata)
                    .await
                    .is_err()
            );
            assert!(counted.gets.lock().expect("gets").is_empty());
        }
        let batch = prepared
            .expiration
            .finish(
                &TaskContext::default(),
                &store,
                &url,
                Ok(metadata),
                IcebergProcedureType::ExpireSnapshots
                    .descriptor()
                    .expect("descriptor")
                    .schema(),
            )
            .await
            .expect("committed expiration returns counts");
        assert_eq!(counted.gets.lock().expect("gets").is_empty(), !enabled);
        assert_eq!(
            counted.deletes.lock().expect("deletes").is_empty(),
            !enabled
        );
        let expected = if enabled { [1, 1, 1, 1, 2, 1] } else { [0; 6] };
        for (column, expected) in batch.columns().iter().zip(expected) {
            assert_eq!(
                column
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("count")
                    .value(0),
                expected,
            );
        }
        for path in paths {
            assert_eq!(counted.inner.get(&path).await.is_ok(), !enabled);
        }
    }
}

#[tokio::test]
async fn cleanup_failures_retry_independently_with_bounded_concurrency_and_exact_counts() {
    use std::sync::atomic::Ordering;

    use crate::io::test_store::TestStore;

    for concurrency in [1, 2, 8] {
        let (store, url, mut metadata) = fixture().await;
        store
            .base
            .put(&Path::from("table/data/1.parquet"), "live data".into())
            .await
            .expect("data");
        let mut injected = TestStore::new(store.base.clone());
        injected.yield_deletes = true;
        let mut op = operation();
        op.concurrency = concurrency;
        let mut prepared = op
            .prepare(&TaskContext::default(), &store, &url, &metadata)
            .await
            .expect("prepare");
        let mut expected_attempts = HashMap::from([(Path::from("table/metadata/list.avro"), 1)]);
        let mut survivors = vec![];
        let mut removed = vec![Path::from("table/metadata/list.avro")];
        let mut missing = HashSet::new();
        // Each kind has immediate success, two retry boundaries, exhaustion,
        // and NotFound both immediately and after a transient failure.
        for kind in 0..6 {
            for (case, failures, absent) in [
                (0, 0, false),
                (1, 1, false),
                (2, 2, false),
                (3, 4, false),
                (4, 0, true),
                (5, 1, true),
            ] {
                let path = Path::from(format!("table/candidate-{kind}-{case}"));
                if absent {
                    missing.insert(path.clone());
                } else {
                    injected
                        .inner
                        .put(&path, "candidate bytes".into())
                        .await
                        .expect("candidate");
                }
                injected
                    .delete_failures
                    .lock()
                    .expect("faults")
                    .insert(path.clone(), failures);
                expected_attempts.insert(path.clone(), (failures + 1).min(3));
                if case == 3 {
                    survivors.push(path.clone());
                } else {
                    removed.push(path.clone());
                }
                prepared.expiration.candidates.paths.insert(
                    path.into(),
                    InventoryEntry {
                        kind,
                        selected: true,
                    },
                );
            }
        }
        injected.delete_not_found = Arc::new(missing);
        let injected = Arc::new(injected);
        let store = StoreContext::new(injected.clone(), &url).expect("injected store");
        metadata
            .snapshots
            .retain(|snapshot| snapshot.snapshot_id == 20);
        let mut live = vec![];
        for raw in [
            "table/data/1.parquet",
            "table/metadata/input-0.avro",
            "table/metadata/new-list.avro",
        ] {
            let path = Path::from(raw);
            let bytes = injected
                .inner
                .get(&path)
                .await
                .expect("live file")
                .bytes()
                .await
                .expect("bytes");
            live.push((path, bytes));
        }
        let batch = prepared
            .expiration
            .finish(
                &TaskContext::default(),
                &store,
                &url,
                Ok(metadata),
                IcebergProcedureType::ExpireSnapshots
                    .descriptor()
                    .expect("descriptor")
                    .schema(),
            )
            .await
            .expect("best effort cleanup");
        assert_eq!(batch.num_rows(), 1);
        let counts: Vec<_> = batch
            .columns()
            .iter()
            .map(|column| {
                column
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("count")
                    .value(0)
            })
            .collect();
        assert_eq!(counts, [5, 5, 5, 5, 6, 5]);
        // Compare multisets, not HashMap scheduling order.
        let mut attempts = HashMap::new();
        for path in injected.deletes.lock().expect("attempts").iter() {
            *attempts.entry(path.clone()).or_insert(0) += 1;
        }
        assert_eq!(attempts, expected_attempts, "concurrency={concurrency}");
        assert_eq!(injected.active_deletes.load(Ordering::SeqCst), 0);
        let maximum = injected.max_active_deletes.load(Ordering::SeqCst);
        assert!(
            maximum > 0 && maximum <= concurrency,
            "maximum={maximum}, limit={concurrency}"
        );
        if concurrency > 1 {
            assert!(maximum > 1, "deletes must actually overlap");
        }
        for path in survivors {
            assert_eq!(
                injected
                    .inner
                    .get(&path)
                    .await
                    .expect("failed delete preserves file")
                    .bytes()
                    .await
                    .expect("bytes")
                    .as_ref(),
                b"candidate bytes"
            );
            assert_eq!(
                injected.delete_failures.lock().expect("remaining failures")[&path],
                1
            );
        }
        for path in removed {
            assert!(
                matches!(
                    injected.inner.get(&path).await,
                    Err(object_store::Error::NotFound { .. })
                ),
                "{path}"
            );
        }
        for (path, bytes) in live {
            assert!(
                !attempts.contains_key(&path),
                "reader-reachable file attempted: {path}"
            );
            assert_eq!(
                injected
                    .inner
                    .get(&path)
                    .await
                    .expect("live file preserved")
                    .bytes()
                    .await
                    .expect("bytes"),
                bytes
            );
        }
    }
}

#[tokio::test]
async fn selected_inventory_preserves_file_kinds_and_shared_statistics() {
    let mut position = entry(2, FormatVersion::V3);
    position.data_file.content = DataContentType::PositionDeletes;
    let mut equality = entry(3, FormatVersion::V3);
    equality.data_file.content = DataContentType::EqualityDeletes;
    let (store, url, mut metadata, _) = rewrite_fixture(
        FormatVersion::V3,
        vec![(0, vec![entry(1, FormatVersion::V3), position, equality])],
        false,
    )
    .await;
    let mut retained = metadata.snapshots[0].clone();
    retained.snapshot_id = 20;
    retained.timestamp_ms = 500;
    retained.parent_snapshot_id = Some(10);
    metadata.snapshots.insert(0, retained);
    metadata.current_snapshot_id = Some(20);
    for id in [20, 10] {
        metadata.statistics.push(
            serde_json::from_value(serde_json::json!({
                "snapshot-id": id, "statistics-path": "metadata/shared.puffin",
                "file-size-in-bytes": 1, "file-footer-size-in-bytes": 0, "blob-metadata": []
            }))
            .expect("statistics"),
        );
    }
    let prepared = operation()
        .prepare(&TaskContext::default(), &store, &url, &metadata)
        .await
        .expect("prepare");
    for (raw, kind) in [
        ("data/1.parquet", 0),
        ("data/2.parquet", 1),
        ("data/3.parquet", 2),
        ("metadata/input-0.avro", 3),
        ("metadata/list.avro", 4),
        ("metadata/shared.puffin", 5),
    ] {
        let path = checked_path(&store, &url, raw).expect("path");
        assert_eq!(
            prepared
                .expiration
                .candidates
                .paths
                .get(&path.into())
                .expect("candidate")
                .kind,
            kind
        );
    }
    assert_eq!(prepared.expiration.candidates.paths.len(), 6);
}

#[tokio::test]
async fn inventory_stops_prefetching_lists_when_descriptors_exceed_the_limit() {
    use crate::io::test_store::TestStore;

    let (store, url, mut metadata) = fixture().await;
    let list = Path::from("metadata/list.avro");
    let count = DEFAULT_MANIFEST_FETCH_CONCURRENCY * 2;
    while metadata.snapshots.len() < count {
        let mut snapshot = metadata.snapshots.last().expect("snapshot").clone();
        snapshot.parent_snapshot_id = Some(snapshot.snapshot_id);
        snapshot.snapshot_id += 1;
        snapshot.manifest_list = format!("metadata/list-{}.avro", snapshot.snapshot_id);
        store
            .prefixed
            .copy(&list, &Path::from(snapshot.manifest_list.as_str()))
            .await
            .expect("copy list");
        metadata.snapshots.push(snapshot);
    }
    let counted = Arc::new(TestStore::new(store.base));
    let store = StoreContext::new(counted.clone(), &url).expect("counted store");
    // The list paths fit, but the first manifest descriptor exceeds the inventory.
    assert!(matches!(
        inventory_with_limit(&store, &url, &metadata, None, count).await,
        Err(DataFusionError::Plan(_))
    ));
    let reads = counted.gets.lock().expect("counts").len();
    assert!(
        (1..=DEFAULT_MANIFEST_FETCH_CONCURRENCY).contains(&reads),
        "{reads} reads"
    );
}

#[tokio::test]
async fn inventory_limit_counts_retained_paths_and_noop_validates_them() {
    let (store, url, mut metadata) = fixture().await;
    for ids in [HashSet::from([10]), HashSet::new()] {
        assert!(
            inventory_with_limit(&store, &url, &metadata, Some(&ids), 3)
                .await
                .is_err()
        );
        let result = inventory_with_limit(&store, &url, &metadata, Some(&ids), 4)
            .await
            .expect("global union fits");
        assert_eq!(result.paths.len(), if ids.is_empty() { 0 } else { 3 });
    }
    let mut op = operation();
    op.older_than_ms = Some(0);
    metadata.statistics.push(
        serde_json::from_value(serde_json::json!({
            "snapshot-id": 20, "statistics-path": "memory://foreign/table/stats.puffin?ambiguous",
            "file-size-in-bytes": 1, "file-footer-size-in-bytes": 0, "blob-metadata": []
        }))
        .expect("statistics"),
    );
    assert!(
        op.prepare(&TaskContext::default(), &store, &url, &metadata)
            .await
            .is_err()
    );
    metadata.statistics.clear();
    metadata.snapshots[1].key_id = Some("encrypted".into());
    assert!(
        op.prepare(&TaskContext::default(), &store, &url, &metadata)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn retention_strict_boundary_explicit_ids_and_staged_snapshots() {
    let (_, _, mut metadata) = fixture().await;
    let mut op = operation();
    assert_eq!(
        op.select(&metadata).expect("selection").0,
        HashSet::from([10])
    );
    op.retain_last = Some(2);
    assert!(op.select(&metadata).expect("selection").0.is_empty());
    op.snapshot_ids = HashSet::from([10, 999]);
    assert_eq!(
        op.select(&metadata).expect("selection").0,
        HashSet::from([10])
    );
    op.snapshot_ids.insert(20);
    assert!(op.select(&metadata).is_err());
    op = operation();
    let mut staged = metadata.snapshots[1].clone();
    staged.snapshot_id = 30;
    staged.parent_snapshot_id = None;
    metadata.snapshots.push(staged);
    assert_eq!(
        op.select(&metadata).expect("recent staged").0,
        HashSet::from([10])
    );
    metadata.snapshots[2].timestamp_ms = 499;
    assert_eq!(
        op.select(&metadata).expect("old staged").0,
        HashSet::from([10, 30])
    );
    metadata
        .properties
        .insert("gc.enabled".into(), "false".into());
    metadata.snapshots.clear();
    assert!(op.select(&metadata).is_err());
}

#[tokio::test]
async fn refs_age_by_snapshot_and_branch_overrides() {
    let (_, _, mut metadata) = fixture().await;
    metadata.refs.insert(
        "tag".into(),
        SnapshotReference {
            snapshot_id: 10,
            retention: SnapshotRetention::Tag {
                max_ref_age_ms: Some(1000),
            },
        },
    );
    assert!(
        operation()
            .select(&metadata)
            .expect("tag boundary")
            .0
            .is_empty()
    );
    let mut op = operation();
    op.now_ms += 1;
    let (expired, removed) = op.select(&metadata).expect("aged tag");
    assert_eq!(expired, HashSet::from([10]));
    assert_eq!(removed, vec!["tag"]);
    metadata.refs.insert(
        "branch".into(),
        SnapshotReference {
            snapshot_id: 20,
            retention: SnapshotRetention::Branch {
                min_snapshots_to_keep: Some(2),
                max_snapshot_age_ms: None,
                max_ref_age_ms: None,
            },
        },
    );
    assert!(op.select(&metadata).expect("branch count").0.is_empty());
    op.snapshot_ids.insert(10);
    assert_eq!(
        op.select(&metadata).expect("explicit overrides count").0,
        HashSet::from([10])
    );
    op.snapshot_ids.insert(20);
    assert!(op.select(&metadata).is_err());
}

#[tokio::test]
async fn guard_checks_authority_before_resolving_but_allows_external_same_store() {
    let (store, url, _) = fixture().await;
    assert!(checked_path(&store, &url, "memory://other/table/data").is_err());
    assert!(checked_path(&store, &url, "s3://bucket/table/data").is_err());
    assert!(checked_path(&store, &url, "memory://bucket/elsewhere/data").is_ok());
    assert_eq!(
        checked_path(&store, &url, "metadata/list.avro").expect("relative"),
        checked_path(&store, &url, "memory://bucket/table/metadata/list.avro").expect("absolute")
    );
}

#[tokio::test]
async fn catalog_pointer_must_identify_the_same_object_as_a_table_scan() {
    let (store, url, _) = fixture().await;
    for raw in [
        "table/metadata/v1.metadata.json",
        "memory://bucket/table/new metadata/v1.metadata.json",
        "memory://other/table/new metadata/v1.metadata.json",
    ] {
        assert!(
            checked_metadata_pointer(&store, &url, raw).is_err(),
            "{raw}"
        );
    }
    for raw in [
        "/table/metadata/v1.metadata.json",
        "memory://bucket/table/new%20metadata/v1.metadata.json",
        "memory://other/table/metadata/v1.metadata.json",
    ] {
        assert_eq!(
            checked_metadata_pointer(&store, &url, raw).expect("pointer"),
            crate::table::metadata_loader::metadata_location_to_object_path(raw).expect("reader")
        );
    }
}

#[tokio::test]
async fn shared_manifests_refresh_and_missing_files_are_safe() {
    let (store, url, metadata) = fixture().await;
    let schema = IcebergProcedureType::ExpireSnapshots
        .descriptor()
        .expect("descriptor")
        .schema();
    let prepared = operation()
        .prepare(&TaskContext::default(), &store, &url, &metadata)
        .await
        .expect("prepare");
    assert_eq!(prepared.expiration.candidates.paths.len(), 3);
    // A concurrent restoration observed by refresh protects the candidate.
    let batch = prepared
        .expiration
        .finish(
            &TaskContext::default(),
            &store,
            &url,
            Ok(metadata.clone()),
            schema.clone(),
        )
        .await
        .expect("finish");
    assert_eq!(
        batch
            .column(4)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count")
            .value(0),
        0
    );
    let prepared = operation()
        .prepare(&TaskContext::default(), &store, &url, &metadata)
        .await
        .expect("prepare");
    let mut current = metadata.clone();
    current.snapshots.remove(0);
    store
        .prefixed
        .delete(&Path::from("metadata/list.avro"))
        .await
        .expect("missing file");
    let batch = prepared
        .expiration
        .finish(&TaskContext::default(), &store, &url, Ok(current), schema)
        .await
        .expect("finish");
    assert_eq!(
        batch
            .column(4)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count")
            .value(0),
        1
    );
    assert!(
        store
            .prefixed
            .get(&Path::from("metadata/input-0.avro"))
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn encoded_uri_paths_preserve_live_paths_and_do_not_touch_double_escaped_keys() {
    let (store, url, mut metadata) = fixture().await;
    let literal = Path::parse("table/metadata/shared%3A.puffin").expect("literal path");
    let double = Path::parse("table/metadata/shared%253A.puffin").expect("double escaped path");
    // Prove the Path API distinction instead of treating URI escapes as decoded bytes.
    assert_eq!(Path::from("table/metadata/shared%3A.puffin"), double);
    for path in [&literal, &double] {
        store
            .base
            .put(path, b"sentinel".to_vec().into())
            .await
            .expect("put");
    }
    assert_eq!(
        checked_path(
            &store,
            &url,
            "memory://bucket/table/metadata/shared%3A.puffin"
        )
        .expect("encoded URI"),
        literal
    );
    let stats = |id, path: &str| {
        serde_json::from_value(serde_json::json!({
            "snapshot-id": id, "statistics-path": path, "file-size-in-bytes": 8,
            "file-footer-size-in-bytes": 0, "blob-metadata": []
        }))
        .expect("statistics")
    };
    metadata.statistics = vec![
        stats(10, "memory://bucket/table/metadata/shared%3A.puffin"),
        stats(20, "memory://bucket/table/metadata/shared%3A.puffin"),
    ];
    let prepared = operation()
        .prepare(&TaskContext::default(), &store, &url, &metadata)
        .await
        .expect("prepare aliases");
    assert!(
        prepared
            .expiration
            .candidates
            .paths
            .contains_key(&literal.clone().into())
    );
    let mut current = metadata.clone();
    current.snapshots.remove(0);
    current.statistics.remove(0);
    let schema = IcebergProcedureType::ExpireSnapshots
        .descriptor()
        .expect("descriptor")
        .schema();
    prepared
        .expiration
        .finish(
            &TaskContext::default(),
            &store,
            &url,
            Ok(current),
            schema.clone(),
        )
        .await
        .expect("finish");
    assert!(store.base.get(&literal).await.is_ok());
    assert!(store.base.get(&double).await.is_ok());
    // Once genuinely unreachable, remove exactly the literal key, not its encoded sibling.
    Expiration {
        external_stores: HashMap::new(),
        candidates: Inventory {
            paths: HashMap::from([(
                literal.clone().into(),
                InventoryEntry {
                    kind: 5,
                    selected: true,
                },
            )]),
            ..Inventory::default()
        },
        concurrency: 1,
        table_uuid: metadata.table_uuid,
        location: metadata.location.clone(),
    }
    .finish(
        &TaskContext::default(),
        &store,
        &url,
        Ok({
            let mut current = metadata;
            current.snapshots.clear();
            current.statistics.clear();
            current
        }),
        schema,
    )
    .await
    .expect("finish unreachable");
    assert!(store.base.get(&literal).await.is_err());
    assert!(store.base.get(&double).await.is_ok());
}

#[tokio::test]
async fn non_uri_paths_must_match_both_data_and_manifest_readers() {
    let (store, url, _) = fixture().await;
    for raw in [
        "/table/data/shared%3A.parquet",
        "data/shared%3A.parquet",
        "/table/data/part=a?b/file.parquet",
        "data/part=a?b/file.parquet",
    ] {
        let error = checked_path(&store, &url, raw).expect_err("ambiguous path");
        assert!(
            error.to_string().contains("ambiguous non-URI path"),
            "{error}"
        );
    }
    let relative = "data/shared%3A.parquet";
    assert_ne!(
        store.resolve(relative).expect("manifest path").1,
        Path::from(relative),
        "relative manifest reads preserve escapes whereas data reads encode them"
    );
    for raw in [
        "/table/data/shared.parquet",
        "data/shared.parquet",
        "memory://bucket/table/data/part=a%3Ab/file.parquet",
        "memory://bucket/table/data/shared%253A.parquet",
    ] {
        let path = checked_path(&store, &url, raw).expect("unambiguous path");
        assert_eq!(
            path,
            store.resolve_to_absolute_path(raw).expect("data path")
        );
        let (reader, manifest_path) = store.resolve(raw).expect("manifest path");
        let physical = if Arc::ptr_eq(reader, &store.base) {
            manifest_path
        } else {
            Path::parse(format!("{}/{manifest_path}", store.prefix_path)).expect("absolute key")
        };
        assert_eq!(path, physical);
    }
}

#[tokio::test]
async fn ambiguous_inventory_paths_fail_preflight_without_mutation() {
    use futures::TryStreamExt;

    use crate::spec::{ManifestListWriteContext, ManifestListWriter};

    for raw in ["/table/data/shared%3A.parquet", "data/shared%3A.parquet"] {
        for kind in ["data", "manifest", "list", "statistics"] {
            let mut input = entry(1, FormatVersion::V3);
            if kind == "data" {
                input.data_file.file_path = raw.into();
            }
            let (store, url, mut metadata, mut descriptors) =
                rewrite_fixture(FormatVersion::V3, vec![(0, vec![input])], false).await;
            if kind == "manifest" {
                descriptors[0].manifest_path = raw.into();
                let mut writer = ManifestListWriter::new();
                writer.append(descriptors[0].clone());
                let bytes = writer
                    .to_bytes_with_context(ManifestListWriteContext {
                        version: FormatVersion::V3,
                        snapshot_id: 10,
                        parent_snapshot_id: None,
                        sequence_number: 0,
                        first_row_id: None,
                    })
                    .expect("list");
                store
                    .prefixed
                    .put(&Path::from("metadata/list.avro"), bytes.into())
                    .await
                    .expect("list");
            } else if kind == "list" {
                metadata.snapshots[0].manifest_list = raw.into();
            } else if kind == "statistics" {
                metadata.statistics.push(
                    serde_json::from_value(serde_json::json!({
                        "snapshot-id": 10, "statistics-path": raw, "file-size-in-bytes": 8,
                        "file-footer-size-in-bytes": 0, "blob-metadata": []
                    }))
                    .expect("statistics"),
                );
            }
            let before = store
                .base
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .expect("inventory");
            metadata.ensure_required_format_fields();
            let metadata_before = metadata.to_json().expect("metadata");
            let error = operation()
                .prepare(&TaskContext::default(), &store, &url, &metadata)
                .await
                .err()
                .expect("preflight refusal");
            assert!(
                error.to_string().contains("ambiguous non-URI path"),
                "{kind}: {error}"
            );
            assert_eq!(metadata.to_json().expect("metadata"), metadata_before);
            assert_eq!(
                store
                    .base
                    .list(None)
                    .try_collect::<Vec<_>>()
                    .await
                    .expect("inventory"),
                before
            );
        }
    }
}

#[tokio::test]
async fn windows_drive_aliases_are_rejected_before_publication_on_every_platform() {
    let (store, _, mut metadata) = fixture().await;
    let url = Url::parse("file:///C:/warehouse/t/").expect("Windows URI");
    let literal = checked_path(
        &store,
        &url,
        "file:///C:/warehouse/t/metadata/shared.puffin",
    )
    .expect("URI key");
    store
        .base
        .put(&literal, b"live statistics".to_vec().into())
        .await
        .expect("sentinel");
    for raw in [
        "C:/warehouse/t/metadata/shared.puffin",
        "C:\\warehouse\\t\\metadata\\shared.puffin",
    ] {
        assert!(checked_path(&store, &url, raw).is_err());
        metadata.statistics = vec![
            serde_json::from_value(serde_json::json!({
                "snapshot-id": 20, "statistics-path": raw, "file-size-in-bytes": 15,
                "file-footer-size-in-bytes": 0, "blob-metadata": []
            }))
            .expect("statistics"),
        ];
        assert!(
            operation()
                .prepare(&TaskContext::default(), &store, &url, &metadata)
                .await
                .is_err()
        );
        assert_eq!(
            store
                .base
                .get(&literal)
                .await
                .expect("preserved sentinel")
                .bytes()
                .await
                .expect("bytes")
                .as_ref(),
            b"live statistics"
        );
    }
}

#[tokio::test]
async fn expiration_rejects_ambiguous_onelake_workspaces_in_retained_snapshots() {
    check_expiration_alias("11111111-2222-3333-4444-555555555555/lake").await;
}

#[tokio::test]
async fn expiration_rejects_ambiguous_onelake_items_in_retained_snapshots() {
    check_expiration_alias("My%20Workspace%2520/11111111-2222-3333-4444-555555555555").await;
}

async fn check_expiration_alias(alias_path: &str) {
    let (source, _, mut metadata) = fixture().await;
    let host = "https://onelake.blob.fabric.microsoft.com";
    let root = format!("{host}/My%20Workspace%2520/lake/table");
    let alias = format!("{host}/{alias_path}/table");
    let url = Url::parse(&root).expect("url");
    let store = StoreContext::new(source.base.clone(), &url).expect("store");
    metadata.location = root.clone();
    for name in ["list.avro", "new-list.avro", "input-0.avro"] {
        store
            .base
            .copy(
                &Path::from(format!("table/metadata/{name}")),
                &Path::parse(format!("My Workspace%20/lake/table/metadata/{name}")).expect("key"),
            )
            .await
            .expect("copy");
    }
    let shared = Path::from("metadata/shared.puffin");
    store
        .prefixed
        .put(&shared, "live".into())
        .await
        .expect("put");
    let stats = |id, location: &str| {
        serde_json::from_value(serde_json::json!({
            "snapshot-id": id,
            "statistics-path": format!("{location}/metadata/shared.puffin"),
            "file-size-in-bytes": 4, "file-footer-size-in-bytes": 0, "blob-metadata": []
        }))
        .expect("statistics")
    };
    let ctx = TaskContext::default();
    metadata.statistics = vec![stats(10, &root), stats(20, &alias)];
    assert!(matches!(
        operation().prepare(&ctx, &store, &url, &metadata).await,
        Err(DataFusionError::Plan(message)) if message.contains("workspace")
    ));

    // Different encodings of the same workspace are safe. A new, unverified
    // alias observed only after publication must preserve every candidate.
    metadata.statistics[1] = stats(20, &root.replace("My", "%4Dy"));
    let prepared = operation()
        .prepare(&ctx, &store, &url, &metadata)
        .await
        .expect("prepare");
    metadata.snapshots.remove(0);
    metadata.statistics = vec![stats(20, &alias)];
    let result = prepared
        .expiration
        .finish(
            &ctx,
            &store,
            &url,
            Ok(metadata),
            IcebergProcedureType::ExpireSnapshots
                .descriptor()
                .expect("descriptor")
                .schema(),
        )
        .await
        .expect("safe finish");
    for column in result.columns() {
        assert_eq!(
            column
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count")
                .value(0),
            0
        );
    }
    store
        .prefixed
        .head(&shared)
        .await
        .expect("retained statistics");
    store
        .prefixed
        .head(&Path::from("metadata/list.avro"))
        .await
        .expect("preserved candidate");
}

#[tokio::test]
async fn expiration_checks_onelake_workspaces_before_fetching_manifest_lists() {
    let (source, _, mut metadata) = fixture().await;
    let url = Url::parse("https://onelake.blob.fabric.microsoft.com/table/").expect("url");
    let store = StoreContext::new(source.base, &url).expect("store");
    metadata.location = url.to_string();
    metadata.snapshots[1].manifest_list =
        "https://onelake.blob.fabric.microsoft.com/table2/metadata/new-list.avro".into();
    assert!(matches!(
        operation().prepare(&TaskContext::default(), &store, &url, &metadata).await,
        Err(DataFusionError::Plan(message)) if message.contains("workspace")
    ));
}

#[test]
fn onelake_metadata_aliases_are_not_distinct_statistics_stores() {
    let table =
        Url::parse("abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com/table").expect("table");
    for raw in [
        "abfss://11111111-2222-3333-4444-555555555555@onelake.dfs.fabric.microsoft.com/table/stats",
        "abfss://My%20Workspace@onelake.blob.fabric.microsoft.com/table/stats",
    ] {
        let file = Url::parse(raw).expect("statistics");
        assert!(external_metadata_store(&table, &file).is_err());
    }
}

#[tokio::test]
async fn azure_container_is_part_of_storage_identity() {
    let (store, _, _) = fixture().await;
    let url =
        Url::parse("abfss://container@account.dfs.core.windows.net/table/").expect("Azure URL");
    assert!(
        checked_path(
            &store,
            &url,
            "abfss://container@account.dfs.core.windows.net/external/file"
        )
        .is_ok()
    );
    for path in [
        "abfss://other@account.dfs.core.windows.net/table/file",
        "abfss://container@other.dfs.core.windows.net/table/file",
        "abfs://container@account.dfs.core.windows.net/table/file",
    ] {
        assert!(checked_path(&store, &url, path).is_err());
    }
}

#[tokio::test]
async fn disjoint_expirations_keep_shared_candidates_until_fresh_reachability() {
    let (store, url, mut metadata) = fixture().await;
    // A statistics container belongs only to the two disjoint expired snapshots.
    let mut head = metadata.snapshots[1].clone();
    head.snapshot_id = 30;
    head.timestamp_ms = 1000;
    head.parent_snapshot_id = Some(20);
    // Statistics containers model physical sharing independently of manifest encoding.
    metadata.snapshots.push(head);
    metadata.current_snapshot_id = Some(30);
    let shared = "memory://bucket/table/metadata/shared.puffin";
    for id in [10, 20] {
        metadata.statistics.push(
            serde_json::from_value(serde_json::json!({
                "snapshot-id": id, "statistics-path": shared, "file-size-in-bytes": 1,
                "file-footer-size-in-bytes": 1, "blob-metadata": []
            }))
            .expect("statistics"),
        );
    }
    let path = checked_path(&store, &url, shared).expect("path");
    store
        .base
        .put(&path, vec![0].into())
        .await
        .expect("statistics");
    let mut op = operation();
    op.older_than_ms = Some(0);
    op.snapshot_ids = HashSet::from([10]);
    let first = op
        .prepare(&TaskContext::default(), &store, &url, &metadata)
        .await
        .expect("first inventory");
    op.snapshot_ids = HashSet::from([20]);
    let second = op
        .prepare(&TaskContext::default(), &store, &url, &metadata)
        .await
        .expect("second inventory");
    assert!(
        first
            .expiration
            .candidates
            .paths
            .contains_key(&path.clone().into())
    );
    assert!(
        second
            .expiration
            .candidates
            .paths
            .contains_key(&path.clone().into())
    );
    let schema = IcebergProcedureType::ExpireSnapshots
        .descriptor()
        .expect("descriptor")
        .schema();
    metadata
        .snapshots
        .retain(|snapshot| snapshot.snapshot_id != 10);
    metadata.statistics.retain(|file| file.snapshot_id != 10);
    first
        .expiration
        .finish(
            &TaskContext::default(),
            &store,
            &url,
            Ok(metadata.clone()),
            schema.clone(),
        )
        .await
        .expect("first finish");
    assert!(store.base.get(&path).await.is_ok());
    metadata
        .snapshots
        .retain(|snapshot| snapshot.snapshot_id != 20);
    metadata.statistics.clear();
    second
        .expiration
        .finish(&TaskContext::default(), &store, &url, Ok(metadata), schema)
        .await
        .expect("second finish");
    assert!(store.base.get(&path).await.is_err());
}

#[tokio::test]
async fn changed_identity_and_unreadable_retained_inventory_preserve_candidates() {
    for fault in 0..3 {
        let (store, url, mut metadata) = fixture().await;
        let prepared = operation()
            .prepare(&TaskContext::default(), &store, &url, &metadata)
            .await
            .expect("prepare");
        metadata.snapshots.remove(0);
        match fault {
            0 => metadata.table_uuid = Some(uuid::Uuid::new_v4()),
            1 => metadata.location.push_str("/other"),
            _ => metadata.snapshots[0].manifest_list = "metadata/unreadable.avro".into(),
        }
        let batch = prepared
            .expiration
            .finish(
                &TaskContext::default(),
                &store,
                &url,
                Ok(metadata),
                IcebergProcedureType::ExpireSnapshots
                    .descriptor()
                    .expect("descriptor")
                    .schema(),
            )
            .await
            .expect("safe finish");
        for column in batch.columns() {
            assert_eq!(
                column
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("count")
                    .value(0),
                0
            );
        }
        assert!(
            store
                .prefixed
                .get(&Path::from("metadata/list.avro"))
                .await
                .is_ok()
        );
    }
}

#[tokio::test]
async fn expiration_requirements_guard_observed_heads_but_not_unseen_refs_or_properties() {
    let (store, url, mut metadata) = fixture().await;
    metadata.refs.insert(
        "tag".into(),
        SnapshotReference {
            snapshot_id: 20,
            retention: SnapshotRetention::Tag {
                max_ref_age_ms: None,
            },
        },
    );
    let mut op = operation();
    op.clean_metadata = true;
    let prepared = op
        .prepare(&TaskContext::default(), &store, &url, &metadata)
        .await
        .expect("prepare");
    assert!(
        prepared
            .requirements
            .contains(&TableRequirement::RefSnapshotIdMatch {
                r#ref: "main".into(),
                snapshot_id: Some(20)
            })
    );
    assert!(
        prepared
            .requirements
            .contains(&TableRequirement::RefSnapshotIdMatch {
                r#ref: "tag".into(),
                snapshot_id: Some(20)
            })
    );
    assert!(
        prepared
            .requirements
            .contains(&TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: metadata.current_schema_id
            })
    );
    assert!(
        prepared
            .requirements
            .contains(&TableRequirement::DefaultSpecIdMatch {
                default_spec_id: metadata.default_spec_id
            })
    );
    assert_eq!(prepared.requirements.len(), 4);
}

#[tokio::test]
async fn failed_refresh_preserves_all_candidates() {
    let (store, url, metadata) = fixture().await;
    let prepared = operation()
        .prepare(&TaskContext::default(), &store, &url, &metadata)
        .await
        .expect("prepare");
    prepared
        .expiration
        .finish(
            &TaskContext::default(),
            &store,
            &url,
            Err(DataFusionError::Execution("refresh failed".into())),
            IcebergProcedureType::ExpireSnapshots
                .descriptor()
                .expect("descriptor")
                .schema(),
        )
        .await
        .expect("best effort");
    assert!(
        store
            .prefixed
            .get(&Path::from("metadata/list.avro"))
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn cleanup_failure_keeps_confirmed_publication_without_replay() {
    use std::sync::atomic::Ordering;

    use crate::io::test_store::TestStore;
    use crate::procedure::snapshot::commit_snapshot_operation;

    let (store, url, mut metadata) = fixture().await;
    metadata.ensure_required_format_fields();
    store
        .prefixed
        .put(
            &Path::from("metadata/v1.metadata.json"),
            metadata.to_json().expect("json").into(),
        )
        .await
        .expect("metadata");
    let candidate = Path::from("table/metadata/list.avro");
    let before = store
        .base
        .get(&candidate)
        .await
        .expect("candidate")
        .bytes()
        .await
        .expect("bytes");
    let mut injected = TestStore::new(store.base);
    injected.reject_delete = Some(candidate.to_string());
    let injected = Arc::new(injected);
    let ctx = datafusion::execution::TaskContext::default();
    ctx.runtime_env()
        .register_object_store(&url, injected.clone());
    let batch = commit_snapshot_operation(
        &ctx,
        &url,
        &[],
        None,
        operation(),
        IcebergProcedureType::ExpireSnapshots
            .descriptor()
            .expect("descriptor")
            .schema(),
    )
    .await
    .expect("cleanup failure must not fail committed operation");
    let counts: Vec<_> = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count")
                .value(0)
        })
        .collect();
    assert_eq!(counts, [0; 6]);
    assert_eq!(
        injected.artifact_deletes(&url, 1),
        vec![candidate.clone(); 3]
    );
    assert_eq!(
        injected
            .inner
            .get(&candidate)
            .await
            .expect("preserved")
            .bytes()
            .await
            .expect("bytes"),
        before
    );
    let bytes = injected
        .inner
        .get(&Path::from("table/metadata/v2.metadata.json"))
        .await
        .expect("confirmed publication")
        .bytes()
        .await
        .expect("metadata bytes");
    let committed = TableMetadata::from_json(&bytes).expect("committed metadata");
    assert_eq!(
        committed
            .snapshots
            .iter()
            .map(|s| s.snapshot_id)
            .collect::<Vec<_>>(),
        vec![20]
    );
    assert_eq!(committed.current_snapshot_id, Some(20));
    assert_eq!(committed.table_uuid, metadata.table_uuid);
    // One metadata publication, a hint reservation and the version hint.
    assert_eq!(injected.puts.load(Ordering::SeqCst), 3);
    assert!(matches!(
        injected
            .inner
            .get(&Path::from("table/metadata/v3.metadata.json"))
            .await,
        Err(object_store::Error::NotFound { .. })
    ));
}

#[tokio::test]
async fn publication_faults_never_delete_candidates() {
    use crate::io::test_store::{PutFault, TestStore};
    use crate::procedure::snapshot::commit_snapshot_operation;
    for fault in [PutFault::Reject, PutFault::LostAckUnreadable] {
        let (store, url, metadata) = fixture().await;
        store
            .prefixed
            .put(
                &Path::from("metadata/v1.metadata.json"),
                metadata.to_json().expect("json").into(),
            )
            .await
            .expect("metadata");
        let mut injected = TestStore::new(store.base);
        injected.fault = Some(("v2.metadata.json".into(), fault));
        let injected = Arc::new(injected);
        let ctx = datafusion::execution::TaskContext::default();
        ctx.runtime_env()
            .register_object_store(&url, injected.clone());
        assert!(
            commit_snapshot_operation(
                &ctx,
                &url,
                &[],
                None,
                operation(),
                IcebergProcedureType::ExpireSnapshots
                    .descriptor()
                    .expect("descriptor")
                    .schema()
            )
            .await
            .is_err()
        );
        assert!(injected.deletes.lock().expect("deletes").is_empty());
    }
}

#[test]
fn floor_micros_and_array_nulls_survive_serialization() {
    let procedure = IcebergProcedureType::ExpireSnapshots
        .descriptor()
        .expect("descriptor");
    let invocation = LakeProcedureInvocation {
        procedure,
        arguments: vec![
            LakeProcedureValue::Utf8("t".into()),
            LakeProcedureValue::TimestampMicros(-1),
            LakeProcedureValue::Null,
            LakeProcedureValue::Null,
            LakeProcedureValue::Null,
            LakeProcedureValue::Int64Array(vec![Some(1), None, Some(1)]),
            LakeProcedureValue::Null,
        ],
    };
    let json = serde_json::to_vec(&invocation).expect("serialize");
    let decoded: LakeProcedureInvocation = serde_json::from_slice(&json).expect("deserialize");
    assert_eq!(invocation, decoded);
    let op = ExpireSnapshots::from_invocation(&decoded).expect("arguments");
    assert_eq!(op.older_than_ms, Some(-1));
    assert_eq!(op.snapshot_ids, HashSet::from([1]));
}

#[tokio::test]
async fn external_statistics_reachability_uses_the_store_and_key() {
    for shared in [false, true] {
        let (store, table, mut metadata) = fixture().await;
        let ctx = TaskContext::default();
        let external = Url::parse("memory://external/").expect("external store URL");
        let other = Arc::new(object_store::memory::InMemory::new());
        ctx.runtime_env()
            .register_object_store(&external, other.clone());
        let key = Path::from("stats/shared");
        other.put(&key, "external".into()).await.expect("put");
        store.base.put(&key, "table".into()).await.expect("put");
        let statistic = |id, path: Url| {
            serde_json::from_value(serde_json::json!({
                "snapshot-id": id, "statistics-path": path.as_str(), "file-size-in-bytes": 8
            }))
            .expect("partition statistic")
        };
        let expired = external
            .join(key.as_ref())
            .expect("external statistics URL");
        let retained = if shared {
            expired.clone()
        } else {
            table.join("/stats/shared").expect("table statistics URL")
        };
        metadata.partition_statistics = vec![statistic(10, expired), statistic(20, retained)];
        let prepared = operation()
            .prepare(&ctx, &store, &table, &metadata)
            .await
            .expect("prepare");
        metadata.snapshots.retain(|s| s.snapshot_id != 10);
        metadata.partition_statistics.remove(0);
        let schema = IcebergProcedureType::ExpireSnapshots
            .descriptor()
            .expect("descriptor")
            .schema();
        let batch = prepared
            .expiration
            .finish(&ctx, &store, &table, Ok(metadata), schema)
            .await
            .expect("finish");
        assert_eq!(
            batch
                .column(5)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count")
                .value(0),
            i64::from(!shared)
        );
        assert_eq!(other.head(&key).await.is_ok(), shared);
        assert!(store.base.head(&key).await.is_ok());
    }
}

#[test]
fn same_table_location_ignores_trailing_slashes() {
    assert!(same_table_location(
        "s3://bucket/warehouse/table/",
        "s3://bucket/warehouse/table"
    ));
    assert!(same_table_location(
        "s3://bucket/warehouse/table///",
        "s3://bucket/warehouse/table"
    ));
    assert_eq!(strip_trailing_slashes("/"), "/");
    assert_eq!(strip_trailing_slashes("///"), "/");
    assert_eq!(strip_trailing_slashes("file:///"), "file:///");
    assert_eq!(strip_trailing_slashes(""), "");
    assert!(!same_table_location(
        "s3://bucket/warehouse/table1",
        "s3://bucket/warehouse/table2"
    ));
}

#[test]
fn onelake_inventory_checks_only_table_store_keys()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let table = Url::parse("abfss://ws@onelake.dfs.fabric.microsoft.com/lake/table/")?;
    let store = StoreContext::new(Arc::new(object_store::memory::InMemory::new()), &table)?;
    let mut inventory = Inventory {
        onelake_item: Some(onelake_item_prefix(&table)?),
        ..Default::default()
    };
    let scope = InventoryScope::Expiration(None);
    let mut record = |raw| {
        let file = scope.location(&store, &table, raw, true)?;
        inventory.record(
            file,
            InventoryEntry {
                kind: 5,
                selected: true,
            },
            MAX_PATHS,
        )
    };
    record("abfss://stats@account.dfs.core.windows.net/other/file.puffin")?;
    assert!(record("abfss://ws@onelake.dfs.fabric.microsoft.com/other/file.puffin").is_err());
    assert_eq!(inventory.paths.len(), 1);
    Ok(())
}
