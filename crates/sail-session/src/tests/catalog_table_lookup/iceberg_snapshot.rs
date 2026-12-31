// SPDX-License-Identifier: Apache-2.0

use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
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

const FRIENDLY_ROOT: &str = "memory://friendly/ws/i/";
const CANONICAL_ROOT: &str = "memory://guid/i/";

async fn canonical_root_fixture() -> TestResult<(Fixture, Arc<InMemory>, Arc<InMemory>)> {
    let fixture = Fixture::try_new(&[]).await?;
    fixture
        .session
        .extension::<DataSourceRegistry>()?
        .register_data_source(Arc::new(IcebergLakeSource))?;
    let friendly = register_memory_store(&fixture, "memory://friendly")?;
    let guid = register_memory_store(&fixture, "memory://guid")?;
    Ok((fixture, friendly, guid))
}

#[tokio::test]
async fn test_iceberg_canonical_root_path_pin_applies_to_catalog_alias() -> TestResult {
    let (fixture, _, guid) = canonical_root_fixture().await?;
    let (path, contents) = metadata(1);
    guid.put(&path, contents.replace(LOCATION, CANONICAL_ROOT).into())
        .await?;

    let mut options = create_table_options(&["k", "v"]);
    options.location = Some(FRIENDLY_ROOT.to_string());
    options.properties = vec![
        ("table_type".to_string(), "ICEBERG".to_string()),
        (
            "metadata_location".to_string(),
            format!("{CANONICAL_ROOT}metadata/v2.metadata.json"),
        ),
    ];
    fixture
        .session
        .extension::<CatalogManager>()?
        .create_table(&["i"], options)
        .await?;
    // Publish the catalog version after the direct path read has pinned v1.
    fixture.on_request("i", async move {
        let (path, contents) = metadata(2);
        let _ = guid
            .put(&path, contents.replace(LOCATION, CANONICAL_ROOT).into())
            .await;
    })?;

    let plan = union_all([
        select(read_path("iceberg", CANONICAL_ROOT, &[]), &["k"]),
        select(read_table(&["i"], &[]), &["k"]),
    ])?;
    assert_eq!(iceberg_columns(&fixture, plan).await?, vec![1, 1]);
    assert_eq!(
        iceberg_columns(&fixture, read(read_table(&["i"], &[]))).await?,
        vec![2]
    );
    Ok(())
}

#[tokio::test]
async fn test_iceberg_canonical_root_paths_with_distinct_uuids_read_separate_tables() -> TestResult
{
    let (fixture, friendly, guid) = canonical_root_fixture().await?;
    let (path, contents) = metadata(1);
    friendly
        .put(
            &Path::from(format!("ws/{path}")),
            contents.replace(LOCATION, CANONICAL_ROOT).into(),
        )
        .await?;

    // Both metadata files name the same root, but the direct path has a different UUID.
    let other = metadata(2).1.replace(LOCATION, CANONICAL_ROOT).replace(
        "9c12d441-03fe-4693-9a96-a0705ddf69c1",
        "11111111-2222-4333-8444-555555555555",
    );
    guid.put(&path, other.into()).await?;
    let plan = union_all([
        select(read_path("iceberg", FRIENDLY_ROOT, &[]), &["k"]),
        select(read_path("iceberg", CANONICAL_ROOT, &[]), &["k"]),
    ])?;
    assert_eq!(iceberg_columns(&fixture, plan).await?, vec![1, 2]);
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

async fn run_sql_collect(
    session: &SessionContext,
    sql: &str,
) -> Result<Vec<datafusion::arrow::array::RecordBatch>, String> {
    let ast = parse_one_statement(sql).map_err(|e| e.to_string())?;
    let spec_plan = from_ast_statement(ast).map_err(|e| e.to_string())?;
    let logical = Box::pin(
        PlanResolver::new(session, Arc::new(PlanConfig::default()))
            .with_shared_ctes()
            .resolve_named_plan(spec_plan),
    )
    .await
    .map_err(|e| e.to_string())?
    .plan;
    let physical = Box::pin(session.state().create_physical_plan(&logical))
        .await
        .map_err(|e| e.to_string())?;
    let batches = Box::pin(collect(physical, session.state().task_ctx()))
        .await
        .map_err(|e| e.to_string())?;
    Ok(batches)
}

async fn try_new_sql_iceberg_table(create_sql: &str) -> TestResult<(Fixture, Arc<InMemory>)> {
    let fixture = Fixture::try_new(&[]).await?;
    let store = register_memory_store(&fixture, "memory:///")?;
    fixture
        .session
        .extension::<DataSourceRegistry>()?
        .register_data_source(Arc::new(IcebergLakeSource))?;
    run_sql_collect(
        &fixture.session,
        "CREATE TABLE hook (k BIGINT, v BIGINT) USING iceberg LOCATION 'memory:///hook/'",
    )
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    run_sql_collect(&fixture.session, create_sql)
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    Ok((fixture, store))
}

fn collect_kv_rows(
    batches: &[datafusion::arrow::array::RecordBatch],
) -> TestResult<Vec<(i64, i64)>> {
    let mut rows = Vec::new();
    for batch in batches {
        let ks = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .ok_or("expected Int64Array for k")?;
        let vs = batch
            .column(1)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .ok_or("expected Int64Array for v")?;
        for i in 0..batch.num_rows() {
            rows.push((ks.value(i), vs.value(i)));
        }
    }
    rows.sort();
    Ok(rows)
}

async fn query_kv_rows(session: &SessionContext, sql: &str) -> TestResult<Vec<(i64, i64)>> {
    let batches = Box::pin(run_sql_collect(session, sql))
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    collect_kv_rows(&batches)
}

async fn current_iceberg_snapshot_id(session: &SessionContext) -> TestResult<Option<i64>> {
    let url = IcebergLakeSource::parse_table_url(vec![LOCATION.to_string()]).await?;
    let table = sail_iceberg::table::Table::load(&session.state(), url).await?;
    Ok(table.metadata().current_snapshot().map(|s| s.snapshot_id()))
}

fn iceberg_commit_expected_snapshot_id(
    physical: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
) -> TestResult<Option<Option<i64>>> {
    let mut expected = None;
    physical.apply(|plan| {
        if let Some(commit) = (plan.as_ref() as &dyn std::any::Any)
            .downcast_ref::<sail_iceberg::physical_plan::IcebergCommitExec>()
        {
            expected = Some(commit.expected_snapshot_id());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(expected.flatten())
}

fn iceberg_writer_base_schema_info(
    physical: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
) -> TestResult<Option<(i32, i32, Option<i64>)>> {
    let mut info = None;
    physical.apply(|plan| {
        if let Some(writer) = (plan.as_ref() as &dyn std::any::Any)
            .downcast_ref::<sail_iceberg::physical_plan::IcebergWriterExec>()
            && let Some(base) = &writer.write_context().base_table
        {
            info = Some((
                base.current_schema_id,
                base.last_column_id,
                base.current_snapshot_id.filter(|&id| id != -1),
            ));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(info)
}

fn has_iceberg_commit_exec(
    physical: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
) -> TestResult<bool> {
    let mut found = false;
    physical.apply(|plan| {
        if (plan.as_ref() as &dyn std::any::Any)
            .downcast_ref::<sail_iceberg::physical_plan::IcebergCommitExec>()
            .is_some()
        {
            found = true;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}

fn require_err<T, E>(result: Result<T, E>, message: &str) -> TestResult<E> {
    match result {
        Ok(_) => Err(message.into()),
        Err(err) => Ok(err),
    }
}

fn parse_query_plan(sql: &str) -> TestResult<spec::QueryPlan> {
    match from_ast_statement(parse_one_statement(sql)?)? {
        spec::Plan::Query(q) => Ok(q),
        _ => Err(format!("expected query plan for: {sql}").into()),
    }
}

fn make_iceberg_path_write_plan(
    input_query: spec::QueryPlan,
    mode: spec::SaveMode,
    options: Vec<(String, String)>,
) -> spec::Plan {
    spec::Plan::Command(spec::CommandPlan::new(spec::CommandNode::Write(
        spec::Write {
            input: Box::new(input_query),
            source: Some("iceberg".to_string()),
            save_type: spec::SaveType::Path(LOCATION.to_string()),
            mode: Some(mode),
            sort_columns: vec![],
            partitioning_columns: vec![],
            clustering_columns: vec![],
            bucket_by: None,
            options,
        },
    )))
}

#[tokio::test]
async fn test_iceberg_self_reading_overwrite_empty_bases_write_on_pinned_metadata() -> TestResult {
    let (fixture, _store) = try_new_sql_iceberg_table(
        "CREATE TABLE i (k BIGINT, v BIGINT) USING iceberg LOCATION 'memory:///i/'",
    )
    .await?;
    assert_eq!(current_iceberg_snapshot_id(&fixture.session).await?, None);

    // Commit a concurrent row when `t` is touched after reading empty `i`.
    let session = fixture.session.clone();
    let hook_ok = Arc::new(AtomicBool::new(false));
    let hook_ok_clone = Arc::clone(&hook_ok);
    fixture.on_request("hook", async move {
        let ok = tokio::spawn(async move {
            run_sql_collect(&session, "INSERT INTO i VALUES (9, 90)")
                .await
                .is_ok()
        })
        .await
        .unwrap_or(false);
        hook_ok_clone.store(ok, Ordering::SeqCst);
    })?;

    let sql = "INSERT OVERWRITE i SELECT k, v FROM i UNION ALL SELECT k, v FROM hook";
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    assert!(
        current_iceberg_snapshot_id(&fixture.session)
            .await?
            .is_some()
    );

    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    // The write must stay pinned to the empty snapshot that the statement read (`Some(None)`)
    // rather than picking up the concurrent commit.
    assert_eq!(iceberg_commit_expected_snapshot_id(&physical)?, Some(None));
    assert_eq!(
        iceberg_writer_base_schema_info(&physical)?,
        Some((0, 2, None))
    );
    let err = require_err(
        Box::pin(collect(physical, fixture.session.state().task_ctx())).await,
        "self-reading overwrite must reject concurrent commit",
    )?;
    assert!(
        err.to_string().contains("conflict") || err.to_string().contains("snapshot"),
        "expected commit conflict error, got: {err}"
    );
    assert_eq!(
        query_kv_rows(&fixture.session, "SELECT k, v FROM i ORDER BY k").await?,
        vec![(9, 90)]
    );
    Ok(())
}

#[tokio::test]
async fn test_iceberg_self_reading_overwrite_pins_read_snapshot_and_rejects_concurrent_commit()
-> TestResult {
    let (fixture, _store) = try_new_sql_iceberg_table(
        "CREATE TABLE i (k BIGINT, v BIGINT) USING iceberg LOCATION 'memory:///i/'",
    )
    .await?;
    run_sql_collect(&fixture.session, "INSERT INTO i VALUES (1, 10)")
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    let snap_1 = current_iceberg_snapshot_id(&fixture.session)
        .await?
        .ok_or("expected initial snapshot")?;

    let session = fixture.session.clone();
    let hook_ok = Arc::new(AtomicBool::new(false));
    let hook_ok_clone = Arc::clone(&hook_ok);
    fixture.on_request("hook", async move {
        let ok = tokio::spawn(async move {
            run_sql_collect(&session, "INSERT INTO i VALUES (9, 90)")
                .await
                .is_ok()
        })
        .await
        .unwrap_or(false);
        hook_ok_clone.store(ok, Ordering::SeqCst);
    })?;

    let sql = "INSERT OVERWRITE i SELECT k, v FROM i UNION ALL SELECT k, v FROM hook";
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let snap_2 = current_iceberg_snapshot_id(&fixture.session)
        .await?
        .ok_or("expected second snapshot")?;
    assert_ne!(snap_1, snap_2);

    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    assert_eq!(
        iceberg_commit_expected_snapshot_id(&physical)?,
        Some(Some(snap_1))
    );
    assert!(
        Box::pin(collect(physical, fixture.session.state().task_ctx()))
            .await
            .is_err(),
        "self-reading overwrite must reject concurrent commit"
    );
    assert_eq!(
        query_kv_rows(&fixture.session, "SELECT k, v FROM i ORDER BY k").await?,
        vec![(1, 10), (9, 90)]
    );
    Ok(())
}

#[tokio::test]
async fn test_iceberg_self_reading_write_infer_metadata_uses_pinned_snapshot() -> TestResult {
    let (fixture, store) = try_new_sql_iceberg_table(
        "CREATE TABLE i (k BIGINT, v BIGINT) USING iceberg LOCATION 'memory:///i/'",
    )
    .await?;

    // Concurrent schema evolution (`v2.metadata.json` adds `extra BIGINT`, schema_id=1, last_column_id=3)
    // committed when `t` is touched after `i` was read at `v1`.
    let log = Arc::clone(&store);
    fixture.on_request("hook", async move {
        let v2_contents = format!(
            r#"{{"format-version":2,"table-uuid":"9c12d441-03fe-4693-9a96-a0705ddf69c1","location":"{LOCATION}","last-sequence-number":0,"last-updated-ms":1000,"last-column-id":3,"schemas":[{{"type":"struct","schema-id":0,"fields":[{{"id":1,"name":"k","required":false,"type":"long"}},{{"id":2,"name":"v","required":false,"type":"long"}}]}},{{"type":"struct","schema-id":1,"fields":[{{"id":1,"name":"k","required":false,"type":"long"}},{{"id":2,"name":"v","required":false,"type":"long"}},{{"id":3,"name":"extra","required":false,"type":"long"}}]}}],"current-schema-id":1,"partition-specs":[{{"spec-id":0,"fields":[]}}],"default-spec-id":0,"last-partition-id":999,"sort-orders":[{{"order-id":0,"fields":[]}}],"default-sort-order-id":0,"properties":{{}},"snapshots":[],"snapshot-log":[],"metadata-log":[]}}"#
        );
        let _ = log
            .put(&Path::from("i/metadata/v2.metadata.json"), v2_contents.into())
            .await;
    })?;

    let sql = "INSERT INTO i (k, v) SELECT k, v FROM i UNION ALL SELECT k, v FROM hook";
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    assert_eq!(
        iceberg_writer_base_schema_info(&physical)?,
        Some((0, 2, None))
    );
    Ok(())
}

#[tokio::test]
async fn test_iceberg_non_self_reading_writes_do_not_pin_write_target() -> TestResult {
    let (fixture, _store) = try_new_sql_iceberg_table(
        "CREATE TABLE i (k BIGINT, v BIGINT) USING iceberg LOCATION 'memory:///i/'",
    )
    .await?;
    run_sql_collect(
        &fixture.session,
        "CREATE TABLE src (k BIGINT, v BIGINT) USING iceberg LOCATION 'memory:///src/'",
    )
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    run_sql_collect(&fixture.session, "INSERT INTO src VALUES (7, 70)")
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;

    // Logical planning calls `infer_metadata` on `i` while `src` is pinned in `LakeSnapshotPins`.
    let sql = "INSERT OVERWRITE i SELECT k, v FROM src UNION ALL SELECT 2 AS k, 20 AS v";
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;

    // Concurrent commit to `i` between logical and physical planning must be picked up fresh
    // because `i` was never read by the statement.
    run_sql_collect(&fixture.session, "INSERT INTO i VALUES (9, 90)")
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    let snap_after = current_iceberg_snapshot_id(&fixture.session)
        .await?
        .ok_or("expected concurrent snapshot")?;

    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    assert_eq!(
        iceberg_commit_expected_snapshot_id(&physical)?,
        Some(Some(snap_after))
    );
    Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;
    assert_eq!(
        query_kv_rows(&fixture.session, "SELECT k, v FROM i ORDER BY k").await?,
        vec![(2, 20), (7, 70)]
    );
    Ok(())
}

#[tokio::test]
async fn test_iceberg_time_travel_self_overwrite_does_not_pin_write_target() -> TestResult {
    let (fixture, _store) = try_new_sql_iceberg_table(
        "CREATE TABLE i (k BIGINT, v BIGINT) USING iceberg LOCATION 'memory:///i/'",
    )
    .await?;
    run_sql_collect(&fixture.session, "INSERT INTO i VALUES (1, 10)")
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    let snap_1 = current_iceberg_snapshot_id(&fixture.session)
        .await?
        .ok_or("expected initial snapshot")?;

    let sql = format!("INSERT OVERWRITE i SELECT k, v FROM i VERSION AS OF {snap_1}");
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(&sql)?)?),
    )
    .await?
    .plan;

    run_sql_collect(&fixture.session, "INSERT INTO i VALUES (9, 90)")
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    let snap_2 = current_iceberg_snapshot_id(&fixture.session)
        .await?
        .ok_or("expected second snapshot")?;
    assert_ne!(snap_1, snap_2);

    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    assert_eq!(
        iceberg_commit_expected_snapshot_id(&physical)?,
        Some(Some(snap_2))
    );
    Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;
    assert_eq!(
        query_kv_rows(&fixture.session, "SELECT k, v FROM i ORDER BY k").await?,
        vec![(1, 10)]
    );
    Ok(())
}

#[tokio::test]
async fn test_iceberg_non_committing_write_modes_bypass_snapshot_pins() -> TestResult {
    let self_read_sql =
        "SELECT k, v FROM i UNION ALL SELECT k, v FROM hook UNION ALL SELECT 2 AS k, 20 AS v";

    // Case 1: Target still exists at a newer snapshot -> IgnoreIfExists is a no-op, ErrorIfExists fails.
    for mode in [
        spec::SaveMode::IgnoreIfExists,
        spec::SaveMode::ErrorIfExists,
    ] {
        let (fixture, _store) = try_new_sql_iceberg_table(
            "CREATE TABLE i (k BIGINT, v BIGINT) USING iceberg LOCATION 'memory:///i/'",
        )
        .await?;
        let session = fixture.session.clone();
        fixture.on_request("hook", async move {
            let _ = tokio::spawn(async move {
                let _ = run_sql_collect(&session, "INSERT INTO i VALUES (10, 100)").await;
            })
            .await;
        })?;
        let plan =
            make_iceberg_path_write_plan(parse_query_plan(self_read_sql)?, mode.clone(), vec![]);
        let logical = Box::pin(fixture.resolver().resolve_named_plan(plan))
            .await?
            .plan;
        let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await;
        match mode {
            spec::SaveMode::IgnoreIfExists => {
                let physical = physical?;
                assert!(!has_iceberg_commit_exec(&physical)?);
                Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;
                assert_eq!(
                    query_kv_rows(&fixture.session, "SELECT k, v FROM i ORDER BY k").await?,
                    vec![(10, 100)]
                );
            }
            spec::SaveMode::ErrorIfExists => {
                let err = require_err(
                    physical,
                    "ErrorIfExists must fail on existing Iceberg table",
                )?;
                assert!(
                    err.to_string().contains("Iceberg table already exists"),
                    "expected already-exists error, got: {err}"
                );
            }
            _ => unreachable!(),
        }
    }

    // Case 2: Target metadata was deleted after the read -> non-committing modes inspect current
    // storage rather than trusting the stale read pin.
    let (fixture, store) = try_new_sql_iceberg_table(
        "CREATE TABLE i (k BIGINT, v BIGINT) USING iceberg LOCATION 'memory:///i/'",
    )
    .await?;
    let log = Arc::clone(&store);
    fixture.on_request("hook", async move {
        if let Ok(entries) = log
            .list(Some(&Path::from("i/metadata")))
            .try_collect::<Vec<_>>()
            .await
        {
            for entry in entries {
                let _ = log.delete(&entry.location).await;
            }
        }
    })?;
    let plan = make_iceberg_path_write_plan(
        parse_query_plan(self_read_sql)?,
        spec::SaveMode::ErrorIfExists,
        vec![],
    );
    let logical = Box::pin(fixture.resolver().resolve_named_plan(plan))
        .await?
        .plan;
    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    assert!(has_iceberg_commit_exec(&physical)?);
    Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;
    assert_eq!(
        query_kv_rows(&fixture.session, "SELECT k, v FROM i ORDER BY k").await?,
        vec![(2, 20)]
    );
    Ok(())
}

#[tokio::test]
async fn test_iceberg_self_reading_scoped_overwrites_pin_read_snapshot() -> TestResult {
    for options in [
        vec![("overwrite-mode".to_string(), "dynamic".to_string())],
        vec![("replaceWhere".to_string(), "v = 10".to_string())],
    ] {
        let (fixture, _store) = try_new_sql_iceberg_table(
            "CREATE TABLE i (k BIGINT, v BIGINT) USING iceberg PARTITIONED BY (v) LOCATION 'memory:///i/'",
        )
        .await?;
        run_sql_collect(&fixture.session, "INSERT INTO i VALUES (1, 10)")
            .await
            .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
        let snap_1 = current_iceberg_snapshot_id(&fixture.session)
            .await?
            .ok_or("expected initial snapshot")?;

        let session = fixture.session.clone();
        let hook_ok = Arc::new(AtomicBool::new(false));
        let hook_ok_clone = Arc::clone(&hook_ok);
        fixture.on_request("hook", async move {
            let ok = tokio::spawn(async move {
                run_sql_collect(&session, "INSERT INTO i VALUES (9, 10)")
                    .await
                    .is_ok()
            })
            .await
            .unwrap_or(false);
            hook_ok_clone.store(ok, Ordering::SeqCst);
        })?;

        let plan = make_iceberg_path_write_plan(
            parse_query_plan(
                "SELECT k, v FROM i UNION ALL SELECT k, v FROM hook UNION ALL SELECT 2 AS k, 10 AS v",
            )?,
            spec::SaveMode::Overwrite,
            options.clone(),
        );
        let logical = Box::pin(fixture.resolver().resolve_named_plan(plan))
            .await?
            .plan;
        assert!(hook_ok.load(Ordering::SeqCst));
        let snap_2 = current_iceberg_snapshot_id(&fixture.session)
            .await?
            .ok_or("expected second snapshot")?;
        assert_ne!(snap_1, snap_2);

        let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
        assert_eq!(
            iceberg_commit_expected_snapshot_id(&physical)?,
            Some(Some(snap_1)),
            "options {options:?} must pin expected_snapshot_id to read snapshot {snap_1}"
        );
        assert!(
            Box::pin(collect(physical, fixture.session.state().task_ctx()))
                .await
                .is_err(),
            "scoped overwrite with options {options:?} must reject concurrent commit on matching partition"
        );
    }
    Ok(())
}

#[tokio::test]
async fn test_iceberg_self_reading_append_rejects_recreated_uuid_and_deleted_target() -> TestResult
{
    // Case 1: Empty table dropped & recreated with a new UUID (both identical schema and
    // incompatible schema) must be rejected by `TableRequirement::UuidMatch`.
    for recreated_col_type in ["long", "string"] {
        let (fixture, store) = try_new_sql_iceberg_table(
            "CREATE TABLE i (k BIGINT, v BIGINT) USING iceberg LOCATION 'memory:///i/'",
        )
        .await?;
        let log = Arc::clone(&store);
        fixture.on_request("hook", async move {
            if let Ok(entries) = log
                .list(Some(&Path::from("i/metadata")))
                .try_collect::<Vec<_>>()
                .await
            {
                for entry in entries {
                    let _ = log.delete(&entry.location).await;
                }
            }
            let recreated = format!(
                r#"{{"format-version":2,"table-uuid":"11111111-2222-3333-4444-555555555555","location":"{LOCATION}","last-sequence-number":0,"last-updated-ms":2000,"last-column-id":2,"schemas":[{{"type":"struct","schema-id":0,"fields":[{{"id":1,"name":"k","required":false,"type":"{recreated_col_type}"}},{{"id":2,"name":"v","required":false,"type":"long"}}]}}],"current-schema-id":0,"partition-specs":[{{"spec-id":0,"fields":[]}}],"default-spec-id":0,"last-partition-id":999,"sort-orders":[{{"order-id":0,"fields":[]}}],"default-sort-order-id":0,"properties":{{}},"snapshots":[],"snapshot-log":[],"metadata-log":[]}}"#
            );
            let _ = log
                .put(&Path::from("i/metadata/v1.metadata.json"), recreated.into())
                .await;
        })?;

        let sql = "INSERT INTO i SELECT k, v FROM i UNION ALL SELECT k, v FROM hook UNION ALL SELECT 2 AS k, 20 AS v";
        let logical = Box::pin(
            fixture
                .resolver()
                .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
        )
        .await?
        .plan;
        let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
        let err = require_err(
            Box::pin(collect(physical, fixture.session.state().task_ctx())).await,
            "append onto recreated table with different UUID must fail",
        )?;
        assert!(
            err.to_string().contains("expected table UUID"),
            "expected UUID mismatch error for recreated {recreated_col_type} table, got: {err}"
        );
    }

    // Case 2: Empty table dropped & deleted during planning before self-reading append must fail
    // cleanly on UUID validation rather than crashing inside bootstrap.
    let (fixture, store) = try_new_sql_iceberg_table(
        "CREATE TABLE i (k BIGINT, v BIGINT) USING iceberg LOCATION 'memory:///i/'",
    )
    .await?;
    let log = Arc::clone(&store);
    fixture.on_request("hook", async move {
        if let Ok(entries) = log
            .list(Some(&Path::from("i/metadata")))
            .try_collect::<Vec<_>>()
            .await
        {
            for entry in entries {
                let _ = log.delete(&entry.location).await;
            }
        }
    })?;
    let plan = make_iceberg_path_write_plan(
        parse_query_plan(
            "SELECT k, v FROM i UNION ALL SELECT k, v FROM hook UNION ALL SELECT 2 AS k, 20 AS v",
        )?,
        spec::SaveMode::Append,
        vec![],
    );
    let logical = Box::pin(fixture.resolver().resolve_named_plan(plan))
        .await?
        .plan;
    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    let err = require_err(
        Box::pin(collect(physical, fixture.session.state().task_ctx())).await,
        "append onto deleted pinned table must fail",
    )?;
    assert!(
        err.to_string().contains("UUID"),
        "expected UUID requirement error for deleted target, got: {err}"
    );
    assert!(
        !err.to_string().contains("Missing schema for bootstrap"),
        "deleted target must not fall into bootstrap: {err}"
    );
    Ok(())
}

#[tokio::test]
async fn test_iceberg_mixed_authorities_reject_recreated_table() -> TestResult {
    const CREATE: &str = "CREATE TABLE i (k BIGINT, v BIGINT) USING iceberg LOCATION 'memory:///i/' TBLPROPERTIES ('table_type'='ICEBERG')";
    for plan in [
        from_ast_statement(parse_one_statement(
            "INSERT INTO i SELECT k, v FROM iceberg.`memory:///i/` UNION ALL SELECT k, v FROM hook",
        )?)?,
        make_iceberg_path_write_plan(
            parse_query_plan("SELECT k, v FROM i UNION ALL SELECT k, v FROM hook")?,
            spec::SaveMode::Overwrite,
            vec![],
        ),
    ] {
        let (fixture, store) = try_new_sql_iceberg_table(CREATE).await?;
        let session = fixture.session.clone();
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        fixture.on_request("hook", async move {
            let result = tokio::spawn(async move {
                run_sql_collect(&session, "DROP TABLE i").await?;
                let entries = store
                    .list(Some(&Path::from("i/metadata")))
                    .try_collect::<Vec<_>>()
                    .await
                    .map_err(|e| e.to_string())?;
                for entry in entries {
                    store
                        .delete(&entry.location)
                        .await
                        .map_err(|e| e.to_string())?;
                }
                run_sql_collect(&session, CREATE).await?;
                run_sql_collect(&session, "INSERT INTO i VALUES (9, 90)").await?;
                Ok::<_, String>(())
            })
            .await;
            let _ = tx.send(result);
        })?;

        let logical = Box::pin(fixture.resolver().resolve_named_plan(plan))
            .await?
            .plan;
        rx.try_recv()???;
        let err = require_err(
            Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
            "a mixed path/catalog write must reject a changed table UUID",
        )?;
        assert!(err.to_string().contains("UUID"), "unexpected error: {err}");
        assert_eq!(
            query_kv_rows(&fixture.session, "SELECT k, v FROM i").await?,
            vec![(9, 90)]
        );
    }
    Ok(())
}

#[tokio::test]
async fn test_iceberg_catalog_write_rechecks_legacy_path_pin() -> TestResult {
    let (fixture, store) = try_new_with_iceberg_table().await?;
    let file = Path::from("i/metadata/v1.metadata.json");
    let legacy = |name: &str| {
        format!(
            r#"{{"format-version":1,"location":"{LOCATION}","last-updated-ms":0,"last-column-id":1,
                 "schema":{{"type":"struct","fields":[{{"id":1,"name":"{name}","type":"long","required":false}}]}},
                 "partition-spec":[]}}"#
        )
    };
    store.put(&file, legacy("k").into()).await?;
    let mut options = create_table_options(&["k"]);
    options.location = Some(LOCATION.to_string());
    options.properties = vec![
        ("table_type".to_string(), "ICEBERG".to_string()),
        ("metadata_location".to_string(), format!("memory:///{file}")),
    ];
    fixture
        .session
        .extension::<CatalogManager>()?
        .create_table(&["i_named"], options)
        .await?;
    let sql = "INSERT INTO i_named SELECT k FROM iceberg.`memory:///i/`";
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;

    // The catalog pointer, schema ID, field ID and timestamp are all unchanged.
    store.put(&file, legacy("v").into()).await?;
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "a catalog write must reject a reused metadata file without a UUID",
    )?;
    assert!(err.to_string().contains("UUID"), "unexpected error: {err}");
    Ok(())
}

fn rest_ctas_fixture() -> TestResult<(Fixture, Arc<InMemory>)> {
    let mut catalog = SnapshotCatalogProvider::new(create_memory_catalog()?, TableNames::Exact);
    catalog.iceberg_rest_commits = true;
    let fixture = Fixture::try_new_with_catalog(catalog, false)?;
    let store = register_memory_store(&fixture, "memory:///")?;
    fixture
        .session
        .extension::<DataSourceRegistry>()?
        .register_data_source(Arc::new(IcebergLakeSource))?;
    Ok((fixture, store))
}

#[tokio::test]
async fn test_iceberg_rest_ctas_rejects_recreated_table_at_same_location() -> TestResult {
    use sail_common_datafusion::session::job::JobRunner;
    use sail_execution::job_runner::LocalJobRunner;

    for create in [
        "CREATE TABLE",
        "CREATE OR REPLACE TABLE",
        "CREATE TABLE IF NOT EXISTS",
    ] {
        let (fixture, store) = rest_ctas_fixture()?;
        let sql = format!("{create} i USING iceberg LOCATION 'memory:///i/' AS SELECT 99L AS k");
        let logical = Box::pin(
            fixture
                .resolver()
                .resolve_named_plan(from_ast_statement(parse_one_statement(&sql)?)?),
        )
        .await?
        .plan;
        let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
        // The first refresh resolves to another table with the same schema and location.
        let (file, contents) = metadata(1);
        store.put(&file, contents.clone().into()).await?;
        let runner = LocalJobRunner::default();
        let error = require_err(
            runner
                .execute(&fixture.session, physical)
                .await?
                .try_collect::<Vec<_>>()
                .await,
            "CTAS must reject the replacement table",
        )?;
        assert!(
            error.to_string().contains("Catalog UUID does not match"),
            "{create}: {error}"
        );
        assert_eq!(store.get(&file).await?.bytes().await?, contents);
    }
    Ok(())
}

#[tokio::test]
async fn test_iceberg_rest_ctas_skips_table_created_after_planning() -> TestResult {
    use sail_common_datafusion::session::job::JobRunner;
    use sail_execution::job_runner::LocalJobRunner;

    let (fixture, store) = rest_ctas_fixture()?;
    let sql =
        "CREATE TABLE IF NOT EXISTS i USING iceberg LOCATION 'memory:///i/' AS SELECT 99L AS k";
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    assert!(has_iceberg_commit_exec(&physical)?);

    fixture.create_table_at(&["i"], &["k"], LOCATION).await?;
    let runner = LocalJobRunner::default();
    runner
        .execute(&fixture.session, physical.clone())
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    // Direct DataFusion execution must honor the same precondition.
    collect(physical, fixture.session.task_ctx()).await?;
    assert!(store.list(None).try_collect::<Vec<_>>().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn test_iceberg_rest_write_rejects_reused_metadata_location_with_new_uuid() -> TestResult {
    use datafusion::logical_expr::Extension;
    use sail_common_datafusion::catalog::MetadataPointerAuthority;
    use sail_iceberg::IcebergWriteNode;

    let (fixture, _) = try_new_sql_iceberg_table(
        "CREATE TABLE i (k BIGINT, v BIGINT) USING iceberg LOCATION 'memory:///i/' TBLPROPERTIES ('table_type'='ICEBERG')",
    ).await?;
    let sql = "INSERT INTO i SELECT k, v FROM iceberg.`memory:///i/`";
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    let mut write = None;
    logical.apply(|plan| {
        if let LogicalPlan::Extension(ext) = plan
            && let Some(node) = ext.node.as_any().downcast_ref::<IcebergWriteNode>()
        {
            write = Some((ext.node.inputs()[0].clone(), node.options().clone()));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let (input, mut options) = write.ok_or("missing Iceberg write")?;
    // Simulate a REST catalog reporting a new identity at the same file.
    let context = options
        .lakehouse_table
        .as_mut()
        .ok_or("missing catalog context")?;
    context.pointer = MetadataPointerAuthority::IcebergRest;
    context.table_identity.table_id = Some("11111111-2222-3333-4444-555555555555".to_string());
    let logical = LogicalPlan::Extension(Extension {
        node: Arc::new(IcebergWriteNode::new(Arc::new(input), options)?),
    });
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "a REST UUID change must override a matching metadata location",
    )?;
    assert!(err.to_string().contains("UUID"), "unexpected error: {err}");
    Ok(())
}

#[tokio::test]
async fn test_iceberg_mixed_path_and_catalog_managed_pins_share_table_root() -> TestResult {
    // Case 1: Live path read -> concurrent append -> catalog-managed INSERT OVERWRITE.
    let (fixture, _store) = try_new_sql_iceberg_table(
        "CREATE TABLE i (k BIGINT, v BIGINT) USING iceberg LOCATION 'memory:///i/' TBLPROPERTIES ('table_type'='ICEBERG')",
    )
    .await?;
    run_sql_collect(&fixture.session, "INSERT INTO i VALUES (1, 10)")
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    let snap_1 = current_iceberg_snapshot_id(&fixture.session)
        .await?
        .ok_or("expected snap_1")?;

    let session = fixture.session.clone();
    let hook_ok = Arc::new(AtomicBool::new(false));
    let hook_ok_clone = Arc::clone(&hook_ok);
    fixture.on_request("hook", async move {
        let ok = tokio::spawn(async move {
            run_sql_collect(&session, "INSERT INTO i VALUES (9, 90)")
                .await
                .is_ok()
        })
        .await
        .unwrap_or(false);
        hook_ok_clone.store(ok, Ordering::SeqCst);
    })?;

    let sql = "INSERT OVERWRITE i SELECT k, v FROM iceberg.`memory:///i/` UNION ALL SELECT k, v FROM hook";
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    assert_eq!(
        iceberg_commit_expected_snapshot_id(&physical)?,
        Some(Some(snap_1))
    );
    assert!(
        Box::pin(collect(physical, fixture.session.state().task_ctx()))
            .await
            .is_err(),
        "path read -> catalog-managed overwrite must detect concurrent append"
    );
    assert_eq!(
        query_kv_rows(&fixture.session, "SELECT k, v FROM i ORDER BY k").await?,
        vec![(1, 10), (9, 90)]
    );

    // Case 2: Catalog-managed read -> concurrent append -> path overwrite.
    let snap_2 = current_iceberg_snapshot_id(&fixture.session)
        .await?
        .ok_or("expected snap_2")?;
    let session = fixture.session.clone();
    let hook_ok = Arc::new(AtomicBool::new(false));
    let hook_ok_clone = Arc::clone(&hook_ok);
    fixture.on_request("hook", async move {
        let ok = tokio::spawn(async move {
            run_sql_collect(&session, "INSERT INTO i VALUES (20, 200)")
                .await
                .is_ok()
        })
        .await
        .unwrap_or(false);
        hook_ok_clone.store(ok, Ordering::SeqCst);
    })?;

    let plan = make_iceberg_path_write_plan(
        parse_query_plan("SELECT k, v FROM i UNION ALL SELECT k, v FROM hook")?,
        spec::SaveMode::Overwrite,
        vec![],
    );
    let logical = Box::pin(fixture.resolver().resolve_named_plan(plan))
        .await?
        .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    assert_eq!(
        iceberg_commit_expected_snapshot_id(&physical)?,
        Some(Some(snap_2))
    );
    assert!(
        Box::pin(collect(physical, fixture.session.state().task_ctx()))
            .await
            .is_err(),
        "catalog-managed read -> path overwrite must detect concurrent append"
    );
    assert_eq!(
        query_kv_rows(&fixture.session, "SELECT k, v FROM i ORDER BY k").await?,
        vec![(1, 10), (9, 90), (20, 200)]
    );

    // Case 3: Different table UUID at the same canonical root must NOT alias the read pin.
    let (fixture3, store3) = try_new_with_iceberg_table().await?;
    let recreated_meta = format!(
        r#"{{"format-version":2,"table-uuid":"11111111-2222-3333-4444-555555555555","location":"{LOCATION}","last-sequence-number":0,"last-updated-ms":2000,"last-column-id":2,"schemas":[{{"type":"struct","schema-id":0,"fields":[{{"id":1,"name":"k","required":false,"type":"long"}},{{"id":2,"name":"v","required":false,"type":"long"}}]}}],"current-schema-id":0,"partition-specs":[{{"spec-id":0,"fields":[]}}],"default-spec-id":0,"last-partition-id":999,"sort-orders":[{{"order-id":0,"fields":[]}}],"default-sort-order-id":0,"properties":{{}},"snapshots":[],"snapshot-log":[],"metadata-log":[]}}"#
    );
    store3
        .put(
            &Path::from("i/metadata_other/v1.metadata.json"),
            recreated_meta.into(),
        )
        .await?;
    let register = |file: &str| {
        let mut options = create_table_options(&["k", "v"]);
        options.location = Some(LOCATION.to_string());
        options.properties = vec![
            ("table_type".to_string(), "ICEBERG".to_string()),
            ("metadata_location".to_string(), format!("{LOCATION}{file}")),
        ];
        options
    };
    let manager = fixture3.session.extension::<CatalogManager>()?;
    manager
        .create_table(&["i_other"], register("metadata_other/v1.metadata.json"))
        .await?;
    let plan3 = union_all([
        select(read_path("iceberg", LOCATION, &[]), &["k"]),
        select(read_table(&["i_other"], &[]), &["k"]),
    ])?;
    assert_eq!(iceberg_columns(&fixture3, plan3).await?, vec![1, 2]);

    // A second read of the path must retain its own pin even if the catalog table
    // acquired the first pin at this root.
    let log = Arc::clone(&store3);
    fixture3.on_request("i", async move {
        let (path, contents) = metadata(2);
        let _ = log.put(&path, contents.into()).await;
    })?;
    let plan3 = union_all([
        select(read_table(&["i_other"], &[]), &["k"]),
        select(read_path("iceberg", LOCATION, &[]), &["k"]),
        select(read_table(&["i"], &[]), &["k"]),
        select(
            read_path("iceberg", LOCATION, &[("metadataAsDataRead", "true")]),
            &["k"],
        ),
    ])?;
    assert_eq!(iceberg_columns(&fixture3, plan3).await?, vec![2, 1, 1, 1]);
    assert_eq!(
        iceberg_columns(&fixture3, read(read_path("iceberg", LOCATION, &[]))).await?,
        vec![2]
    );

    // Distinct catalog names can deliberately target different UUIDs at the same root.
    manager
        .create_table(&["i_named"], register("metadata/v2.metadata.json"))
        .await?;
    let sql = "INSERT INTO i_other SELECT k, v FROM i_named";
    let logical = Box::pin(
        fixture3
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    let physical = Box::pin(fixture3.session.state().create_physical_plan(&logical)).await?;
    let expected = sail_iceberg::TableRequirement::UuidMatch {
        uuid: uuid::Uuid::parse_str("11111111-2222-3333-4444-555555555555")?,
    };
    let mut found_target = false;
    physical.apply(|plan| {
        if let Some(writer) = (plan.as_ref() as &dyn std::any::Any)
            .downcast_ref::<sail_iceberg::physical_plan::IcebergWriterExec>()
        {
            found_target = writer.write_context().requirements.contains(&expected);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert!(found_target, "the writer must require i_other's UUID");
    Ok(())
}

#[tokio::test]
async fn test_iceberg_staged_replacement_bypasses_read_pin_on_path_authority() -> TestResult {
    // Case 1: Target dropped & deleted during planning (`replacement.existing == false`) must
    // create the replacement table cleanly instead of hitting an existence-mismatch error.
    let (fixture, store) = try_new_sql_iceberg_table(
        "CREATE TABLE i (k BIGINT, v BIGINT) USING iceberg LOCATION 'memory:///i/'",
    )
    .await?;
    let session = fixture.session.clone();
    let log = Arc::clone(&store);
    fixture.on_request("hook", async move {
        let _ = tokio::spawn(async move {
            let _ = run_sql_collect(&session, "DROP TABLE i").await;
        })
        .await;
        if let Ok(entries) = log
            .list(Some(&Path::from("i/metadata")))
            .try_collect::<Vec<_>>()
            .await
        {
            for entry in entries {
                let _ = log.delete(&entry.location).await;
            }
        }
    })?;

    let sql = "CREATE OR REPLACE TABLE i USING iceberg LOCATION 'memory:///i/' AS SELECT k, v FROM i UNION ALL SELECT k, v FROM hook UNION ALL SELECT 2 AS k, 20 AS v";
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;
    assert_eq!(
        query_kv_rows(&fixture.session, "SELECT k, v FROM i ORDER BY k").await?,
        vec![(2, 20)]
    );

    // Case 2: Target exists with concurrent append during planning (`replacement.existing == true`)
    // follows unpinned replacement semantics consistently with CAS and REST authorities.
    let session = fixture.session.clone();
    let hook_ok = Arc::new(AtomicBool::new(false));
    let hook_ok_clone = Arc::clone(&hook_ok);
    fixture.on_request("hook", async move {
        let ok = tokio::spawn(async move {
            run_sql_collect(&session, "INSERT INTO i VALUES (9, 90)")
                .await
                .is_ok()
        })
        .await
        .unwrap_or(false);
        hook_ok_clone.store(ok, Ordering::SeqCst);
    })?;

    let sql2 = "CREATE OR REPLACE TABLE i USING iceberg LOCATION 'memory:///i/' AS SELECT k + 10 AS k, v FROM i UNION ALL SELECT k, v FROM hook";
    let logical2 = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql2)?)?),
    )
    .await?
    .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let physical2 = Box::pin(fixture.session.state().create_physical_plan(&logical2)).await?;
    Box::pin(collect(physical2, fixture.session.state().task_ctx())).await?;
    assert_eq!(
        query_kv_rows(&fixture.session, "SELECT k, v FROM i ORDER BY k").await?,
        vec![(12, 20)]
    );
    Ok(())
}
