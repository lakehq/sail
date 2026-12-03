// SPDX-License-Identifier: Apache-2.0

use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use sail_iceberg::{IcebergLakeSource, IcebergTableSource};

use super::*;

/// The location of the Iceberg table `i`.
const LOCATION: &str = "memory:///i/";

/// The metadata file of the version of the Iceberg table `i` that has the first `version`
/// of the columns `k` and `v`, and no snapshot.
fn metadata(version: usize) -> (Path, String) {
    let fields = ["k", "v"]
        .iter()
        .take(version)
        .enumerate()
        .map(|(i, name)| {
            format!(
                r#"{{"id":{},"name":"{name}","required":false,"type":"long"}}"#,
                i + 1
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    let contents = format!(
        r#"{{"format-version":2,"table-uuid":"9c12d441-03fe-4693-9a96-a0705ddf69c1","location":"{LOCATION}","last-sequence-number":0,"last-updated-ms":0,"last-column-id":{version},"schemas":[{{"type":"struct","schema-id":0,"fields":[{fields}]}}],"current-schema-id":0,"partition-specs":[{{"spec-id":0,"fields":[]}}],"default-spec-id":0,"last-partition-id":999,"sort-orders":[{{"order-id":0,"fields":[]}}],"default-sort-order-id":0,"properties":{{}},"snapshots":[],"snapshot-log":[],"metadata-log":[]}}"#
    );
    (
        Path::from(format!("i/metadata/v{version}.metadata.json")),
        contents,
    )
}

/// Returns the number of columns of the version of the Iceberg table that each read of
/// the statement reads, in plan order.
async fn iceberg_columns(fixture: &Fixture, plan: spec::Plan) -> TestResult<Vec<usize>> {
    let plan = fixture.resolver().resolve_named_plan(plan).await?.plan;
    let mut columns = vec![];
    plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && scan.source.downcast_ref::<IcebergTableSource>().is_some()
        {
            columns.push(scan.source.schema().fields().len());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(columns)
}

fn register_memory_store(fixture: &Fixture, url: &str) -> TestResult<Arc<InMemory>> {
    let store = Arc::new(InMemory::new());
    fixture.session.runtime_env().register_object_store(
        ObjectStoreUrl::parse(url)?.as_ref(),
        Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
    );
    Ok(store)
}

/// Creates a session with the Iceberg table `i` at its first version, which is also the
/// table `i` of the catalog.
async fn try_new_with_iceberg_table() -> TestResult<(Fixture, Arc<InMemory>)> {
    let fixture = Fixture::try_new(&[]).await?;
    let store = register_memory_store(&fixture, "memory:///")?;
    fixture
        .session
        .extension::<DataSourceRegistry>()?
        .register_data_source(Arc::new(IcebergLakeSource))?;
    let (path, contents) = metadata(1);
    store.put(&path, contents.into()).await?;
    fixture.create_table_at(&["i"], &["k"], LOCATION).await?;
    Ok((fixture, store))
}

#[tokio::test]
async fn test_iceberg_reads_with_other_options_read_one_version_of_the_metadata() -> TestResult {
    let (fixture, store) = try_new_with_iceberg_table().await?;
    // The version with the column `v` is committed when the statement requests the table
    // by name, after the read by path loaded the metadata.
    let log = Arc::clone(&store);
    fixture.on_request("i", async move {
        let (path, contents) = metadata(2);
        let _ = log.put(&path, contents.into()).await;
    })?;
    let plan = union_all(
        [
            read_path("iceberg", LOCATION, &[]),
            read_table(&["i"], &[]),
            read_path("iceberg", LOCATION, &[("metadataAsDataRead", "true")]),
        ]
        .map(|x| select(x, &["k"])),
    )?;
    assert_eq!(iceberg_columns(&fixture, plan).await?, vec![1, 1, 1]);
    // The next statement reads the new version.
    let plan = read(read_path("iceberg", LOCATION, &[]));
    assert_eq!(iceberg_columns(&fixture, plan).await?, vec![2]);
    Ok(())
}

#[tokio::test]
async fn test_iceberg_reads_of_metadata_files_read_their_files() -> TestResult {
    let (fixture, store) = try_new_with_iceberg_table().await?;
    let (path, contents) = metadata(2);
    store.put(&path, contents.into()).await?;
    let file = |version: usize| format!("{LOCATION}metadata/v{version}.metadata.json");
    let (first, second) = (file(1), file(2));
    let plan = union_all(
        [
            read_path(
                "iceberg",
                LOCATION,
                &[("table_type", "ICEBERG"), ("metadata_location", &first)],
            ),
            read_path(
                "iceberg",
                LOCATION,
                &[("table_type", "ICEBERG"), ("metadata_location", &second)],
            ),
        ]
        .map(|x| select(x, &["k"])),
    )?;
    assert_eq!(iceberg_columns(&fixture, plan).await?, vec![1, 2]);
    Ok(())
}

#[tokio::test]
async fn test_iceberg_relative_metadata_locations_read_the_store_of_their_table() -> TestResult {
    let (fixture, _) = try_new_with_iceberg_table().await?;
    // The table `i` in another object store, whose metadata file at the same path has two
    // columns.
    let other = register_memory_store(&fixture, "memory://other")?;
    let (path, _) = metadata(1);
    let (_, contents) = metadata(2);
    other.put(&path, contents.into()).await?;
    let options = [
        ("table_type", "ICEBERG"),
        ("metadata_location", "i/metadata/v1.metadata.json"),
    ];
    let plan = union_all(
        [
            read_path("iceberg", LOCATION, &options),
            read_path("iceberg", "memory://other/i/", &options),
        ]
        .map(|x| select(x, &["k"])),
    )?;
    assert_eq!(iceberg_columns(&fixture, plan).await?, vec![1, 2]);
    Ok(())
}

#[tokio::test]
async fn test_iceberg_explicit_metadata_locations_across_authorities_do_not_collide() -> TestResult
{
    // Two Iceberg reads sharing the same `table_url` with explicit absolute
    // `metadata_location` on different buckets/authorities must not collide on one pin key
    // even when their object paths are identical.
    let (fixture, _) = try_new_with_iceberg_table().await?;

    let store_a = register_memory_store(&fixture, "memory://bucket-a")?;
    let store_b = register_memory_store(&fixture, "memory://bucket-b")?;

    let (path, contents_1) = metadata(1);
    let (_, contents_2) = metadata(2);
    store_a.put(&path, contents_1.into()).await?;
    store_b.put(&path, contents_2.into()).await?;

    let plan = union_all(
        [
            read_path(
                "iceberg",
                LOCATION,
                &[
                    ("table_type", "ICEBERG"),
                    (
                        "metadata_location",
                        "memory://bucket-a/i/metadata/v1.metadata.json",
                    ),
                ],
            ),
            read_path(
                "iceberg",
                LOCATION,
                &[
                    ("table_type", "ICEBERG"),
                    (
                        "metadata_location",
                        "memory://bucket-b/i/metadata/v1.metadata.json",
                    ),
                ],
            ),
        ]
        .map(|x| select(x, &["k"])),
    )?;
    assert_eq!(iceberg_columns(&fixture, plan).await?, vec![1, 2]);
    Ok(())
}

#[tokio::test]
async fn test_iceberg_onelake_different_authority_metadata_shares_pin_with_direct_read()
-> TestResult {
    // A friendly-authority read whose explicit `metadata_location` lives on a GUID
    // authority shares the same pin key as a direct read of that GUID metadata URL.
    let (fixture, _) = try_new_with_iceberg_table().await?;
    let _friendly = register_memory_store(&fixture, "memory://friendly")?;
    let guid = register_memory_store(&fixture, "memory://guid")?;

    let (path, contents_1) = metadata(1);
    let contents_1_guid = contents_1.replace(LOCATION, "memory://guid/i/");
    guid.put(&path, contents_1_guid.into()).await?;

    let guid_log = Arc::clone(&guid);
    fixture.on_request("i", async move {
        let (p, contents_2) = metadata(2);
        let contents_2_guid = contents_2.replace(LOCATION, "memory://guid/i/");
        let _ = guid_log.put(&p, contents_2_guid.into()).await;
    })?;

    let meta_url = "memory://guid/i/metadata/v1.metadata.json";
    let plan = union_all(
        [
            read_path(
                "iceberg",
                "memory://friendly/workspace/i/",
                &[("table_type", "ICEBERG"), ("metadata_location", meta_url)],
            ),
            read_table(&["i"], &[]),
            read_path(
                "iceberg",
                "memory://guid/i/",
                &[("table_type", "ICEBERG"), ("metadata_location", meta_url)],
            ),
        ]
        .map(|x| select(x, &["k"])),
    )?;
    let cols = iceberg_columns(&fixture, plan).await?;
    assert_eq!(cols[0], 1);
    assert_eq!(cols[2], 1);
    Ok(())
}

#[tokio::test]
async fn test_iceberg_time_travel_does_not_hijack_or_block_pins() -> TestResult {
    let (fixture, store) = try_new_with_iceberg_table().await?;
    let meta_v1 = format!(
        r#"{{"format-version":2,"table-uuid":"9c12d441-03fe-4693-9a96-a0705ddf69c1","location":"{LOCATION}","last-sequence-number":1,"last-updated-ms":1000,"last-column-id":1,"schemas":[{{"type":"struct","schema-id":0,"fields":[{{"id":1,"name":"k","required":false,"type":"long"}}]}}],"current-schema-id":0,"partition-specs":[{{"spec-id":0,"fields":[]}}],"default-spec-id":0,"last-partition-id":999,"sort-orders":[{{"order-id":0,"fields":[]}}],"default-sort-order-id":0,"properties":{{}},"current-snapshot-id":101,"refs":{{"main":{{"snapshot-id":101,"type":"branch"}}}},"snapshots":[{{"snapshot-id":101,"sequence-number":1,"timestamp-ms":1000,"manifest-list":"memory:///i/metadata/snap-101.avro","summary":{{"operation":"append"}},"schema-id":0}}],"snapshot-log":[{{"timestamp-ms":1000,"snapshot-id":101}}],"metadata-log":[]}}"#
    );
    let meta_v2 = format!(
        r#"{{"format-version":2,"table-uuid":"9c12d441-03fe-4693-9a96-a0705ddf69c1","location":"{LOCATION}","last-sequence-number":2,"last-updated-ms":2000,"last-column-id":2,"schemas":[{{"type":"struct","schema-id":0,"fields":[{{"id":1,"name":"k","required":false,"type":"long"}}]}},{{"type":"struct","schema-id":1,"fields":[{{"id":1,"name":"k","required":false,"type":"long"}},{{"id":2,"name":"v","required":false,"type":"long"}}]}}],"current-schema-id":1,"partition-specs":[{{"spec-id":0,"fields":[]}}],"default-spec-id":0,"last-partition-id":999,"sort-orders":[{{"order-id":0,"fields":[]}}],"default-sort-order-id":0,"properties":{{}},"current-snapshot-id":202,"refs":{{"main":{{"snapshot-id":202,"type":"branch"}},"t2":{{"snapshot-id":202,"type":"tag"}}}},"snapshots":[{{"snapshot-id":101,"sequence-number":1,"timestamp-ms":1000,"manifest-list":"memory:///i/metadata/snap-101.avro","summary":{{"operation":"append"}},"schema-id":0}},{{"snapshot-id":202,"sequence-number":2,"timestamp-ms":2000,"manifest-list":"memory:///i/metadata/snap-202.avro","summary":{{"operation":"append"}},"schema-id":1}}],"snapshot-log":[{{"timestamp-ms":1000,"snapshot-id":101}},{{"timestamp-ms":2000,"snapshot-id":202}}],"metadata-log":[]}}"#
    );
    store
        .put(&Path::from("i/metadata/v1.metadata.json"), meta_v1.into())
        .await?;

    // Case 1: snapshot-id read first must NOT pin v1 and hijack a subsequent plain read after v2 commits.
    let log1 = Arc::clone(&store);
    let meta_v2_clone = meta_v2.clone();
    fixture.on_request("i", async move {
        let _ = log1
            .put(
                &Path::from("i/metadata/v2.metadata.json"),
                meta_v2_clone.into(),
            )
            .await;
    })?;
    let plan1 = union_all([
        select(
            read_path("iceberg", LOCATION, &[("snapshot-id", "101")]),
            &["k"],
        ),
        select(read_table(&["i"], &[]), &["k"]),
        select(read_path("iceberg", LOCATION, &[]), &["k"]),
    ])?;
    assert_eq!(iceberg_columns(&fixture, plan1).await?, vec![1, 2, 2]);

    // Case 2: plain read pins v1; v2 adds tag `t2`; explicit tag read skips pins and resolves `t2`.
    store
        .delete(&Path::from("i/metadata/v2.metadata.json"))
        .await?;
    let log2 = Arc::clone(&store);
    fixture.on_request("i", async move {
        let _ = log2
            .put(&Path::from("i/metadata/v2.metadata.json"), meta_v2.into())
            .await;
    })?;
    let plan2 = union_all([
        select(read_path("iceberg", LOCATION, &[]), &["k"]),
        select(read_table(&["i"], &[]), &["k"]),
        select(read_path("iceberg", LOCATION, &[("tag", "t2")]), &["k"]),
    ])?;
    assert_eq!(iceberg_columns(&fixture, plan2).await?, vec![1, 1, 2]);
    Ok(())
}

#[tokio::test]
async fn test_iceberg_metadata_location_pin_key_matches_store_and_object_path() -> TestResult {
    let (fixture, store) = try_new_with_iceberg_table().await?;
    // Two distinct metadata files: `/i2/metadata/v2.metadata.json` (2 cols) and
    // `memory:///i/i2/metadata/v2.metadata.json` (1 col). Reading both against
    // `table_url = memory:///i/` must not collide in `IcebergPinKey::MetadataFile`.
    store
        .put(
            &Path::from("i2/metadata/v2.metadata.json"),
            metadata(2).1.into(),
        )
        .await?;
    store
        .put(
            &Path::from("i/i2/metadata/v2.metadata.json"),
            metadata(1).1.into(),
        )
        .await?;

    let plan = union_all([
        select(
            read_path(
                "iceberg",
                LOCATION,
                &[
                    ("table_type", "ICEBERG"),
                    ("metadata_location", "/i2/metadata/v2.metadata.json"),
                ],
            ),
            &["k"],
        ),
        select(
            read_path(
                "iceberg",
                LOCATION,
                &[
                    ("table_type", "ICEBERG"),
                    (
                        "metadata_location",
                        "memory:///i/i2/metadata/v2.metadata.json",
                    ),
                ],
            ),
            &["k"],
        ),
    ])?;
    assert_eq!(iceberg_columns(&fixture, plan).await?, vec![2, 1]);

    // A non-existent relative `metadata/v1.metadata.json` must still fail rather than
    // hitting the pin of `memory:///i/metadata/v1.metadata.json`.
    let missing_plan = union_all([
        select(
            read_path(
                "iceberg",
                LOCATION,
                &[
                    ("table_type", "ICEBERG"),
                    ("metadata_location", "memory:///i/metadata/v1.metadata.json"),
                ],
            ),
            &["k"],
        ),
        select(
            read_path(
                "iceberg",
                LOCATION,
                &[
                    ("table_type", "ICEBERG"),
                    ("metadata_location", "metadata/v1.metadata.json"),
                ],
            ),
            &["k"],
        ),
    ])?;
    assert!(
        iceberg_columns(&fixture, missing_plan).await.is_err(),
        "non-existent relative metadata_location must not be masked by an absolute pin"
    );
    Ok(())
}
