// SPDX-License-Identifier: Apache-2.0

use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::expr::InSubquery;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use sail_delta_lake::{DeltaLakeSource, DeltaTableSource};
use sail_iceberg::IcebergLakeSource;
use sail_logical_plan::row_level::RowLevelWriteNode;

use super::*;

/// The location of the Delta table `d (k BIGINT, v BIGINT)`.
const LOCATION: &str = "memory:///d/";

/// The initial v0 commit of the table `d` with the table ID `id`, optionally adding a data file.
pub(super) fn initial_commit(id: &str, with_file: bool) -> (Path, String) {
    let path = Path::from(format!("d/_delta_log/{:020}.json", 0));
    let schema = r#"{\"type\":\"struct\",\"fields\":[{\"name\":\"k\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},{\"name\":\"v\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}"#;
    let add = if with_file {
        r#"{"add":{"path":"part-0.parquet","partitionValues":{},"size":4,"modificationTime":0,"dataChange":true}}
"#
    } else {
        ""
    };
    let contents = format!(
        r#"{{"protocol":{{"minReaderVersion":1,"minWriterVersion":4}}}}
{{"metaData":{{"id":"{id}","format":{{"provider":"parquet","options":{{}}}},"schemaString":"{schema}","partitionColumns":[],"configuration":{{"delta.enableChangeDataFeed":"true"}}}}}}
{add}"#
    );
    (path, contents)
}

/// The commit of a version of the table `d` with the table ID `id`.
fn commit(version: i64, id: &str) -> (Path, String) {
    if version == 0 {
        return initial_commit(id, true);
    }
    let path = Path::from(format!("d/_delta_log/{version:020}.json"));
    let add = format!(
        r#"{{"add":{{"path":"part-{version}.parquet","partitionValues":{{}},"size":4,"modificationTime":{version},"dataChange":true}}}}"#
    );
    (path, format!("{add}\n"))
}

async fn put(store: &InMemory, (path, contents): (Path, String)) -> TestResult {
    store.put(&path, contents.into()).await?;
    Ok(())
}

impl Fixture {
    /// Creates a session with the table `t` and the Delta table `d` initialized with `initial`.
    pub(super) async fn try_new_with_delta_commit(
        initial: (Path, String),
    ) -> TestResult<(Self, Arc<InMemory>)> {
        let fixture = Self::try_new(&[]).await?;
        let store = Arc::new(InMemory::new());
        fixture.session.runtime_env().register_object_store(
            ObjectStoreUrl::parse("memory:///")?.as_ref(),
            Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
        );
        fixture
            .session
            .extension::<DataSourceRegistry>()?
            .register_data_source(Arc::new(DeltaLakeSource))?;
        put(&store, initial).await?;
        let mut options = create_table_options(&["k", "v"]);
        options.format = "delta".to_string();
        options.location = Some(LOCATION.to_string());
        fixture
            .session
            .extension::<CatalogManager>()?
            .create_table(&["d"], options)
            .await?;
        Ok((fixture, store))
    }

    /// Creates a session with the table `t`, which the tests request to commit to the
    /// Delta table `d` in the middle of a statement, and the Delta table `d` at version 0.
    async fn try_new_with_delta_table() -> TestResult<(Self, Arc<InMemory>)> {
        Self::try_new_with_delta_commit(commit(0, "first")).await
    }

    /// Writes the commits when the statement requests the table.
    fn commit_on_request(
        &self,
        table: &str,
        store: &Arc<InMemory>,
        commits: Vec<(Path, String)>,
    ) -> TestResult {
        let store = Arc::clone(store);
        self.on_request(table, async move {
            for commit in commits {
                // A failed commit fails the check of the version that a later
                // statement reads.
                let _ = put(&store, commit).await;
            }
        })
    }

    /// Returns the versions of the Delta table that the statement reads, in plan order.
    async fn delta_versions(&self, plan: spec::Plan) -> TestResult<Vec<i64>> {
        let plan = self.resolver().resolve_named_plan(plan).await?.plan;
        let mut versions = vec![];
        collect_delta_versions(&plan, &mut versions)?;
        Ok(versions)
    }
}

/// Adds the versions of the Delta table that the plan reads, also in the target and in the
/// condition of a row-level write, which are not inputs of the write.
fn collect_delta_versions(
    plan: &LogicalPlan,
    versions: &mut Vec<i64>,
) -> datafusion_common::Result<()> {
    plan.apply(|node| {
        match node {
            LogicalPlan::TableScan(scan) => {
                if let Some(source) = scan.source.downcast_ref::<DeltaTableSource>() {
                    versions.push(source.snapshot().version());
                }
            }
            LogicalPlan::Extension(extension) => {
                if let Some(write) = extension.node.as_any().downcast_ref::<RowLevelWriteNode>() {
                    collect_delta_versions(write.raw_target(), versions)?;
                    if let Some(condition) = write.condition() {
                        condition.expr.apply(|expr| {
                            if let Expr::InSubquery(InSubquery { subquery, .. }) = expr {
                                collect_delta_versions(&subquery.subquery, versions)?;
                            }
                            Ok(TreeNodeRecursion::Continue)
                        })?;
                    }
                }
            }
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

#[tokio::test]
async fn test_delta_reads_by_name_and_by_path_read_one_version() -> TestResult {
    let (fixture, store) = Fixture::try_new_with_delta_table().await?;
    // The read by name loads version 0, and the commit of version 1 comes before the
    // read by path, which reads version 0 as well.
    fixture.commit_on_request("t", &store, vec![commit(1, "first")])?;
    let plan = union_all(vec![
        read_table(&["d"], &[]),
        read_table(&["t"], &[]),
        read_path("delta", LOCATION, &[]),
    ])?;
    assert_eq!(fixture.delta_versions(plan).await?, vec![0, 0]);
    // The next statement reads version 1.
    fixture.commit_on_request("t", &store, vec![commit(2, "first")])?;
    let plan = union_all(vec![
        read_path("delta", LOCATION, &[]),
        read_table(&["t"], &[]),
        read_table(&["d"], &[]),
    ])?;
    assert_eq!(fixture.delta_versions(plan).await?, vec![1, 1]);
    // Reads with other options read one version as well.
    fixture.commit_on_request("t", &store, vec![commit(3, "first")])?;
    let plan = union_all(vec![
        read_path("delta", LOCATION, &[("metadataAsDataRead", "true")]),
        read_table(&["t"], &[]),
        read_path("delta", LOCATION, &[("deltaLogReplayStrategy", "hash")]),
        read_table(&["d"], &[("metadataAsDataRead", "true")]),
    ])?;
    assert_eq!(fixture.delta_versions(plan).await?, vec![2, 2, 2]);
    let plan = read(read_table(&["d"], &[]));
    assert_eq!(fixture.delta_versions(plan).await?, vec![3]);
    Ok(())
}

#[tokio::test]
async fn test_delta_reads_read_one_version_when_the_statement_reads_the_location_as_iceberg()
-> TestResult {
    let (fixture, store) = Fixture::try_new_with_delta_table().await?;
    fixture
        .session
        .extension::<DataSourceRegistry>()?
        .register_data_source(Arc::new(IcebergLakeSource))?;
    // The location also has the metadata of an Iceberg table, as a Delta Lake table with
    // the metadata of Iceberg (UniForm) has. The Iceberg table `t` has its metadata too.
    let fields = r#"{"id":1,"name":"k","required":false,"type":"long"},{"id":2,"name":"v","required":false,"type":"long"}"#;
    for (location, path) in [(LOCATION, "d"), ("memory:///table/", "table")] {
        let metadata = format!(
            r#"{{"format-version":2,"table-uuid":"9c12d441-03fe-4693-9a96-a0705ddf69c1","location":"{location}","last-sequence-number":0,"last-updated-ms":0,"last-column-id":2,"schemas":[{{"type":"struct","schema-id":0,"fields":[{fields}]}}],"current-schema-id":0,"partition-specs":[{{"spec-id":0,"fields":[]}}],"default-spec-id":0,"last-partition-id":999,"sort-orders":[{{"order-id":0,"fields":[]}}],"default-sort-order-id":0,"properties":{{}},"snapshots":[],"snapshot-log":[],"metadata-log":[]}}"#
        );
        let file = Path::from(format!("{path}/metadata/v1.metadata.json"));
        put(&store, (file, metadata)).await?;
    }
    // The read as Iceberg comes between the Delta Lake reads, and the commit of version 1
    // comes before the second Delta Lake read, which reads version 0 as well.
    fixture.commit_on_request("t", &store, vec![commit(1, "first")])?;
    let plan = union_all(vec![
        read_path("delta", LOCATION, &[]),
        select(read_path("iceberg", LOCATION, &[]), &["k", "v"]),
        read_table(&["t"], &[]),
        read_path("delta", LOCATION, &[]),
    ])?;
    assert_eq!(fixture.delta_versions(plan).await?, vec![0, 0]);
    Ok(())
}

#[tokio::test]
async fn test_delta_time_travel_and_change_reads_do_not_set_the_version() -> TestResult {
    let (fixture, store) = Fixture::try_new_with_delta_table().await?;
    // Reads that travel in time or read changes neither use nor record the version of
    // the statement, so the later read reads the latest version.
    fixture.commit_on_request("t", &store, vec![commit(1, "first")])?;
    let plan = union_all(vec![
        read_path("delta", LOCATION, &[("versionAsOf", "0")]),
        select(
            read_path(
                "delta",
                LOCATION,
                &[("readChangeFeed", "true"), ("startingVersion", "0")],
            ),
            &["k", "v"],
        ),
        read_table(&["t"], &[]),
        read_table(&["d"], &[]),
        read_table(&["d"], &[("versionAsOf", "0")]),
    ])?;
    assert_eq!(fixture.delta_versions(plan).await?, vec![0, 1, 0]);
    // A read that travels in time after the first read keeps its version.
    fixture.commit_on_request("t", &store, vec![commit(2, "first")])?;
    let plan = union_all(vec![
        read_path("delta", LOCATION, &[]),
        read_table(&["t"], &[]),
        read_path("delta", LOCATION, &[("versionAsOf", "2")]),
        read_table(&["d"], &[]),
    ])?;
    assert_eq!(fixture.delta_versions(plan).await?, vec![1, 2, 1]);
    Ok(())
}

#[tokio::test]
async fn test_delta_table_created_again_is_read_at_the_snapshot_of_the_first_read() -> TestResult {
    let (fixture, store) = Fixture::try_new_with_delta_table().await?;
    fixture.create_table(&["t2"], &["k", "v"]).await?;
    fixture.commit_on_request("t", &store, vec![commit(0, "second"), commit(1, "second")])?;
    fixture.commit_on_request("t2", &store, vec![commit(2, "second")])?;
    // The reads after the table was created again read the snapshot of the first read.
    let plan = union_all(vec![
        read_table(&["d"], &[]),
        read_table(&["t"], &[]),
        read_path("delta", LOCATION, &[]),
        read_table(&["t2"], &[]),
        read_path("delta", LOCATION, &[("deltaLogReplayStrategy", "hash")]),
    ])?;
    assert_eq!(fixture.delta_versions(plan).await?, vec![0, 0, 0]);
    // The next statement reads the new table.
    let plan = read(read_table(&["d"], &[]));
    assert_eq!(fixture.delta_versions(plan).await?, vec![2]);
    Ok(())
}

#[tokio::test]
async fn test_delta_table_created_again_after_a_read_without_files_fails_the_statement()
-> TestResult {
    let (fixture, store) = Fixture::try_new_with_delta_table().await?;
    fixture.commit_on_request("t", &store, vec![commit(0, "second"), commit(1, "second")])?;
    // The first read reads the snapshot without its files, and the read of the data after
    // the table was created again would read another table.
    let plan = reads_without_then_with_files()?;
    assert_replaced(fixture.delta_versions(plan).await);
    Ok(())
}

#[tokio::test]
async fn test_delta_table_created_again_with_fewer_versions_after_a_read_without_files_fails_the_statement()
-> TestResult {
    let (fixture, store) = Fixture::try_new_with_delta_table().await?;
    put(&store, commit(1, "first")).await?;
    // The table is created again with only version 0 after the first read read version 1
    // without its files.
    let log = Arc::clone(&store);
    fixture.on_request("t", async move {
        let _ = log.delete(&commit(1, "first").0).await;
        let _ = put(&log, commit(0, "second")).await;
    })?;
    let plan = reads_without_then_with_files()?;
    assert_replaced(fixture.delta_versions(plan).await);
    Ok(())
}

/// A read of the Delta table `d` without its files, a read of the table `t`, which the tests
/// request to change `d`, and two reads of the data of `d`.
fn reads_without_then_with_files() -> TestResult<spec::Plan> {
    union_all(vec![
        read_path("delta", LOCATION, &[("metadataAsDataRead", "true")]),
        read_table(&["t"], &[]),
        read_table(&["d"], &[]),
        read_path("delta", LOCATION, &[]),
    ])
}

/// Asserts that the statement failed since the Delta table was created again while the
/// statement was planned.
fn assert_replaced(versions: TestResult<Vec<i64>>) {
    let error = versions.err().map(|e| e.to_string()).unwrap_or_default();
    assert!(error.contains("was replaced by another table"), "{error}");
}

#[tokio::test]
async fn test_delta_reads_do_not_load_the_log_again() -> TestResult {
    let (fixture, store) = Fixture::try_new_with_delta_table().await?;
    put(&store, commit(1, "first")).await?;
    // The commits that the first read read are removed, as the cleanup of the log removes
    // the commits before a checkpoint.
    let log = Arc::clone(&store);
    fixture.on_request("t", async move {
        for version in 0..=1 {
            let _ = log.delete(&commit(version, "first").0).await;
        }
    })?;
    let plan = union_all(vec![
        read_table(&["d"], &[]),
        read_table(&["t"], &[]),
        read_path("delta", LOCATION, &[]),
    ])?;
    assert_eq!(fixture.delta_versions(plan).await?, vec![1, 1]);
    Ok(())
}

/// The initial v0 commit of a catalog-managed Delta table `d` with table ID `id`.
fn catalog_managed_initial_commit(id: &str) -> (Path, String) {
    let path = Path::from(format!("d/_delta_log/{:020}.json", 0));
    let schema = r#"{\"type\":\"struct\",\"fields\":[{\"name\":\"k\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},{\"name\":\"v\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}"#;
    let contents = format!(
        r#"{{"commitInfo":{{"timestamp":1700000000000,"inCommitTimestamp":1700000000000}}}}
{{"protocol":{{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["catalogManaged","vacuumProtocolCheck"],"writerFeatures":["catalogManaged","inCommitTimestamp","vacuumProtocolCheck"]}}}}
{{"metaData":{{"id":"{id}","format":{{"provider":"parquet","options":{{}}}},"schemaString":"{schema}","partitionColumns":[],"configuration":{{"delta.feature.catalogManaged":"supported","delta.enableInCommitTimestamps":"true"}}}}}}
{{"add":{{"path":"part-0.parquet","partitionValues":{{}},"size":4,"modificationTime":0,"dataChange":true}}}}
"#
    );
    (path, contents)
}

/// A catalog-managed commit of `version` (> 0) with an `inCommitTimestamp`.
fn catalog_managed_commit(version: i64) -> (Path, String) {
    let path = Path::from(format!("d/_delta_log/{version:020}.json"));
    let timestamp = 1_700_000_000_000 + version;
    let contents = format!(
        r#"{{"commitInfo":{{"timestamp":{timestamp},"inCommitTimestamp":{timestamp}}}}}
{{"add":{{"path":"part-{version}.parquet","partitionValues":{{}},"size":4,"modificationTime":{version},"dataChange":true}}}}
"#
    );
    (path, contents)
}

#[tokio::test]
async fn test_catalog_managed_delta_reads_request_the_ratified_commits_once() -> TestResult {
    let (fixture, store) =
        Fixture::try_new_with_delta_commit(catalog_managed_initial_commit("first")).await?;
    fixture
        .catalog
        .ratifies_delta_commits
        .store(true, Ordering::SeqCst);
    // The log is removed between the reads, as a cleanup of the log after a checkpoint
    // removes the commits that the first read read.
    let log = Arc::clone(&store);
    fixture.on_request("t", async move {
        let _ = log.delete(&commit(0, "first").0).await;
    })?;
    let plan = union_all(vec![
        read_table(&["d"], &[]),
        read_table(&["t"], &[]),
        read_table(&["d"], &[("deltaLogReplayStrategy", "hash")]),
    ])?;
    assert_eq!(fixture.delta_versions(plan).await?, vec![0, 0]);
    let requests = fixture
        .catalog
        .ratified_commit_requests
        .load(Ordering::SeqCst);
    assert_eq!(requests, 1);
    Ok(())
}

#[tokio::test]
async fn test_catalog_managed_delta_read_of_files_after_a_read_without_them_requests_no_commits()
-> TestResult {
    let (fixture, store) =
        Fixture::try_new_with_delta_commit(catalog_managed_initial_commit("first")).await?;
    fixture
        .catalog
        .ratifies_delta_commits
        .store(true, Ordering::SeqCst);
    // The read of the data loads the files of the snapshot that the first read read
    // without them, with the commits that the catalog ratified for that snapshot. The
    // catalog has the commits after version 0 only.
    for version in 1..=2 {
        put(&store, catalog_managed_commit(version)).await?;
    }
    fixture.catalog.ratified_version.store(2, Ordering::SeqCst);
    let plan = union_all(vec![
        read_table(&["d"], &[("metadataAsDataRead", "true")]),
        read_table(&["d"], &[]),
    ])?;
    assert_eq!(fixture.delta_versions(plan).await?, vec![2, 2]);
    let requests = fixture
        .catalog
        .ratified_commit_requests
        .load(Ordering::SeqCst);
    assert_eq!(requests, 1);
    Ok(())
}

#[tokio::test]
async fn test_delta_row_level_target_and_source_read_one_version() -> TestResult {
    for sql in [
        "MERGE INTO d USING (SELECT k, v FROM t UNION ALL \
            SELECT k, v FROM delta.`memory:///d/`) AS s ON d.k = s.k WHEN MATCHED THEN DELETE",
        "UPDATE d SET v = 1 WHERE k IN (SELECT k FROM t UNION ALL \
            SELECT k FROM delta.`memory:///d/`)",
        "DELETE FROM d WHERE k IN (SELECT k FROM t UNION ALL \
            SELECT k FROM delta.`memory:///d/`)",
    ] {
        let (fixture, store) = Fixture::try_new_with_delta_table().await?;
        // The target is read first. The source or the condition reads the table by path
        // after a commit, and reads the version of the target, which the write is
        // validated against.
        fixture.commit_on_request("t", &store, vec![commit(1, "first")])?;
        let versions = fixture
            .delta_versions(from_ast_statement(parse_one_statement(sql)?)?)
            .await?;
        assert!(versions.len() >= 2, "{sql}: {versions:?}");
        assert!(versions.iter().all(|v| *v == 0), "{sql}: {versions:?}");
        let plan = read(read_path("delta", LOCATION, &[]));
        assert_eq!(fixture.delta_versions(plan).await?, vec![1], "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn test_delta_self_reading_overwrite_empty_v0_bases_write_on_pinned_v0() -> TestResult {
    let (fixture, store) =
        Fixture::try_new_with_delta_commit(initial_commit("empty-first", false)).await?;

    // Commit v1 when `t` is touched after reading empty v0 of `d`.
    fixture.commit_on_request("t", &store, vec![commit(1, "empty-first")])?;
    let sql = "INSERT OVERWRITE d SELECT k, v FROM d UNION ALL SELECT k, v FROM t";
    let ast = parse_one_statement(sql)?;
    let spec_plan = from_ast_statement(ast)?;
    let logical = fixture.resolver().resolve_named_plan(spec_plan).await?.plan;
    let physical = fixture
        .session
        .state()
        .create_physical_plan(&logical)
        .await?;
    // Verify the physical DeltaCommitExec pins the empty v0 read snapshot as its write base
    // rather than picking up the concurrent v1 commit.
    let mut base_version = None;
    physical.apply(|plan| {
        if let Some(commit) = (plan.as_ref() as &dyn std::any::Any)
            .downcast_ref::<sail_delta_lake::physical_plan::DeltaCommitExec>()
        {
            base_version = commit
                .commit_context()
                .base_snapshot
                .as_ref()
                .map(|s| s.version);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(base_version, Some(0));
    Ok(())
}

#[tokio::test]
async fn test_delta_cdf_shares_catalog_lookup_and_does_not_hijack_snapshot_pin() -> TestResult {
    let (fixture, store) = Fixture::try_new_with_delta_table().await?;
    put(&store, commit(1, "first")).await?;
    fixture.commit_on_request("t", &store, vec![commit(2, "first")])?;
    let sql = "SELECT d.k, c._change_type FROM d JOIN t ON d.k = t.k JOIN table_changes('default.d', 0) c ON d.k = c.k";
    let resolution = fixture.resolve(sql).await?;
    assert_eq!(resolution.error, None, "{sql}");
    let d_requests = resolution
        .requests
        .iter()
        .filter(|r| r.as_str() == "table d")
        .count();
    assert_eq!(d_requests, 1, "requests: {:?}", resolution.requests);
    Ok(())
}

#[tokio::test]
async fn test_delta_self_reading_write_infer_metadata_uses_pinned_snapshot() -> TestResult {
    let (fixture, store) =
        Fixture::try_new_with_delta_commit(initial_commit("first", false)).await?;

    // Concurrent ALTER TABLE ADD COLUMNS (extra BIGINT) committed as v1 while planning.
    let v1_path = Path::from(format!("d/_delta_log/{:020}.json", 1));
    let v1_schema = r#"{\"type\":\"struct\",\"fields\":[{\"name\":\"k\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},{\"name\":\"v\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},{\"name\":\"extra\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}"#;
    let v1_contents = format!(
        r#"{{"metaData":{{"id":"first","format":{{"provider":"parquet","options":{{}}}},"schemaString":"{v1_schema}","partitionColumns":[],"configuration":{{}}}}}}
"#
    );
    fixture.commit_on_request("t", &store, vec![(v1_path, v1_contents)])?;

    let sql = "INSERT INTO d (k, v) SELECT k, v FROM d UNION ALL SELECT k, v FROM t";
    let ast = parse_one_statement(sql)?;
    let spec_plan = from_ast_statement(ast)?;
    let logical = fixture.resolver().resolve_named_plan(spec_plan).await?.plan;
    let physical = fixture
        .session
        .state()
        .create_physical_plan(&logical)
        .await?;
    let mut base_version = None;
    physical.apply(|plan| {
        if let Some(commit) = (plan.as_ref() as &dyn std::any::Any)
            .downcast_ref::<sail_delta_lake::physical_plan::DeltaCommitExec>()
        {
            base_version = commit
                .commit_context()
                .base_snapshot
                .as_ref()
                .map(|s| s.version);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(base_version, Some(0));
    Ok(())
}

/// Initial v0 commit for `d (k BIGINT, v BIGINT)` with `delta.checkpointInterval = 1`.
fn checkpointed_initial_commit_with_interval(id: &str, interval: usize) -> (Path, String) {
    let path = Path::from(format!("d/_delta_log/{:020}.json", 0));
    let schema = r#"{\"type\":\"struct\",\"fields\":[{\"name\":\"k\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},{\"name\":\"v\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}"#;
    let contents = format!(
        r#"{{"protocol":{{"minReaderVersion":1,"minWriterVersion":4}}}}
{{"metaData":{{"id":"{id}","format":{{"provider":"parquet","options":{{}}}},"schemaString":"{schema}","partitionColumns":[],"configuration":{{"delta.enableChangeDataFeed":"true","delta.checkpointInterval":"{interval}"}}}}}}
"#
    );
    (path, contents)
}

fn checkpointed_initial_commit(id: &str) -> (Path, String) {
    checkpointed_initial_commit_with_interval(id, 1)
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

fn require_err<T, E>(result: Result<T, E>, message: &str) -> TestResult<E> {
    match result {
        Ok(_) => Err(message.into()),
        Err(err) => Ok(err),
    }
}

#[tokio::test]
async fn test_delta_self_reading_insert_succeeds_after_checkpoint_log_cleanup() -> TestResult {
    let (fixture, store) =
        Fixture::try_new_with_delta_commit(checkpointed_initial_commit("first")).await?;

    // Commit a real v1 + checkpoint on the same table ID `"first"`, then delete expired v0
    // after the statement's read has already pinned v0 in memory.
    let session = fixture.session.clone();
    let log = Arc::clone(&store);
    let hook_ok = Arc::new(AtomicBool::new(false));
    let hook_ok_clone = Arc::clone(&hook_ok);
    fixture.on_request("t", async move {
        let insert_ok = tokio::spawn(async move {
            run_sql_collect(&session, "INSERT INTO d VALUES (1, 10)")
                .await
                .is_ok()
        })
        .await
        .unwrap_or(false);
        if insert_ok {
            let checkpoint = Path::from("d/_delta_log/00000000000000000001.checkpoint.parquet");
            let has_checkpoint = log.get(&checkpoint).await.is_ok();
            let deleted_v0 = log.delete(&commit(0, "first").0).await.is_ok();
            hook_ok_clone.store(has_checkpoint && deleted_v0, Ordering::SeqCst);
        }
    })?;

    let sql = "INSERT INTO d SELECT k, v FROM d UNION ALL SELECT k, v FROM t UNION ALL SELECT 2 AS k, 20 AS v";
    let ast = parse_one_statement(sql)?;
    let spec_plan = from_ast_statement(ast)?;
    let logical = Box::pin(fixture.resolver().resolve_named_plan(spec_plan))
        .await?
        .plan;
    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    assert!(
        hook_ok.load(Ordering::SeqCst),
        "hook must have written v1 checkpoint and deleted v0"
    );
    let mut base_version = None;
    physical.apply(|plan| {
        if let Some(commit) = (plan.as_ref() as &dyn std::any::Any)
            .downcast_ref::<sail_delta_lake::physical_plan::DeltaCommitExec>()
        {
            base_version = commit
                .commit_context()
                .base_snapshot
                .as_ref()
                .map(|s| s.version);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    // Advancing to the latest on-disk snapshot avoids replaying deleted commits.
    assert_eq!(base_version, Some(1));

    // Execute the commit end-to-end; v2 must commit cleanly on top of checkpointed v1.
    Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;
    assert!(
        store
            .get(&Path::from("d/_delta_log/00000000000000000002.json"))
            .await
            .is_ok(),
        "expected v2 commit after checkpoint log cleanup"
    );

    let batches = Box::pin(run_sql_collect(
        &fixture.session,
        "SELECT k, v FROM d ORDER BY k",
    ))
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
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
    assert_eq!(rows, vec![(1, 10), (2, 20)]);

    // Multi-commit log cleanup (`checkpointInterval = 2`, deleting both v0 and v1 after v2
    // checkpoint) must also advance cleanly to v2 and commit v3.
    let (fixture, store) =
        Fixture::try_new_with_delta_commit(checkpointed_initial_commit_with_interval("first", 2))
            .await?;
    let session = fixture.session.clone();
    let log = Arc::clone(&store);
    let hook_ok = Arc::new(AtomicBool::new(false));
    let hook_ok_clone = Arc::clone(&hook_ok);
    fixture.on_request("t", async move {
        let inserts_ok = tokio::spawn(async move {
            run_sql_collect(&session, "INSERT INTO d VALUES (10, 100)")
                .await
                .is_ok()
                && run_sql_collect(&session, "INSERT INTO d VALUES (20, 200)")
                    .await
                    .is_ok()
        })
        .await
        .unwrap_or(false);
        if inserts_ok {
            let checkpoint = Path::from("d/_delta_log/00000000000000000002.checkpoint.parquet");
            let has_checkpoint = log.get(&checkpoint).await.is_ok();
            let deleted_v0 = log.delete(&commit(0, "first").0).await.is_ok();
            let deleted_v1 = log.delete(&commit(1, "first").0).await.is_ok();
            hook_ok_clone.store(has_checkpoint && deleted_v0 && deleted_v1, Ordering::SeqCst);
        }
    })?;
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    assert!(
        hook_ok.load(Ordering::SeqCst),
        "hook must have written v2 checkpoint and deleted v0 and v1"
    );
    let mut base_version = None;
    physical.apply(|plan| {
        if let Some(commit) = (plan.as_ref() as &dyn std::any::Any)
            .downcast_ref::<sail_delta_lake::physical_plan::DeltaCommitExec>()
        {
            base_version = commit
                .commit_context()
                .base_snapshot
                .as_ref()
                .map(|s| s.version);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(base_version, Some(2));
    Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;
    let batches = Box::pin(run_sql_collect(
        &fixture.session,
        "SELECT k, v FROM d ORDER BY k",
    ))
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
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
    assert_eq!(rows, vec![(2, 20), (10, 100), (20, 200)]);
    Ok(())
}

#[tokio::test]
async fn test_delta_self_reading_overwrite_fails_cleanly_after_checkpoint_log_cleanup() -> TestResult
{
    for sql in [
        "INSERT OVERWRITE d SELECT k, v FROM d UNION ALL SELECT k, v FROM t UNION ALL SELECT 2 AS k, 20 AS v",
        "INSERT INTO d REPLACE WHERE k = 1 SELECT k, v FROM d UNION ALL SELECT k, v FROM t UNION ALL SELECT 1 AS k, 20 AS v",
    ] {
        let (fixture, store) =
            Fixture::try_new_with_delta_commit(checkpointed_initial_commit("first")).await?;
        let session = fixture.session.clone();
        let log = Arc::clone(&store);
        let hook_ok = Arc::new(AtomicBool::new(false));
        let hook_ok_clone = Arc::clone(&hook_ok);
        fixture.on_request("t", async move {
            let insert_ok = tokio::spawn(async move {
                run_sql_collect(&session, "INSERT INTO d VALUES (1, 10)")
                    .await
                    .is_ok()
            })
            .await
            .unwrap_or(false);
            if insert_ok {
                let checkpoint = Path::from("d/_delta_log/00000000000000000001.checkpoint.parquet");
                let has_checkpoint = log.get(&checkpoint).await.is_ok();
                let deleted_v0 = log.delete(&commit(0, "first").0).await.is_ok();
                hook_ok_clone.store(has_checkpoint && deleted_v0, Ordering::SeqCst);
            }
        })?;
        let logical = Box::pin(
            fixture
                .resolver()
                .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
        )
        .await?
        .plan;
        assert!(
            hook_ok.load(Ordering::SeqCst),
            "hook must have written v1 checkpoint and deleted v0 for `{sql}`"
        );
        let err = require_err(
            Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
            "overwrite after checkpoint log cleanup must fail at planning time",
        )?;
        assert!(
            err.to_string().contains("was replaced by another table"),
            "expected clean planning error for `{sql}`, got: {err}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn test_delta_self_reading_insert_rejects_replaced_table_or_empty_log() -> TestResult {
    // Probe 1A: drop and recreate `d` at v0 with a new table ID and incompatible schema `(a STRING)`.
    let (fixture, store) =
        Fixture::try_new_with_delta_commit(initial_commit("first", false)).await?;
    let replaced_incompatible = (
        Path::from(format!("d/_delta_log/{:020}.json", 0)),
        format!(
            r#"{{"protocol":{{"minReaderVersion":1,"minWriterVersion":4}}}}
{{"metaData":{{"id":"second","format":{{"provider":"parquet","options":{{}}}},"schemaString":"{}","partitionColumns":[],"configuration":{{}}}}}}
"#,
            r#"{\"type\":\"struct\",\"fields\":[{\"name\":\"a\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}"#
        ),
    );
    fixture.commit_on_request("t", &store, vec![replaced_incompatible])?;

    let sql = "INSERT INTO d SELECT k, v FROM d UNION ALL SELECT k, v FROM t";
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "replaced table with incompatible schema must fail",
    )?;
    assert!(
        err.to_string().contains("was replaced by another table"),
        "unexpected error: {err}"
    );
    assert!(
        store
            .get(&Path::from("d/_delta_log/00000000000000000001.json"))
            .await
            .is_err(),
        "must not write commit v1 onto replaced table"
    );

    // Probe 1B: drop and recreate `d` at v0 with a new table ID and identical schema `(k, v)`.
    let (fixture, store) =
        Fixture::try_new_with_delta_commit(initial_commit("first", false)).await?;
    fixture.commit_on_request("t", &store, vec![initial_commit("second", false)])?;

    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "replaced table with identical schema must fail",
    )?;
    assert!(
        err.to_string().contains("was replaced by another table"),
        "unexpected error: {err}"
    );
    assert!(
        store
            .get(&Path::from("d/_delta_log/00000000000000000001.json"))
            .await
            .is_err(),
        "must not write commit v1 onto replaced table"
    );

    // Drop and recreate `d` with a new table ID `"second"`, advance it to checkpointed v1,
    // and delete v0 so `latest.version() > pinned.version()` holds while `id` differs.
    let (fixture, store) =
        Fixture::try_new_with_delta_commit(checkpointed_initial_commit("first")).await?;
    let session = fixture.session.clone();
    let log = Arc::clone(&store);
    let hook_ok = Arc::new(AtomicBool::new(false));
    let hook_ok_clone = Arc::clone(&hook_ok);
    fixture.on_request("t", async move {
        if put(&log, checkpointed_initial_commit("second"))
            .await
            .is_ok()
        {
            let insert_ok = tokio::spawn(async move {
                run_sql_collect(&session, "INSERT INTO d VALUES (9, 90)")
                    .await
                    .is_ok()
            })
            .await
            .unwrap_or(false);
            if insert_ok {
                let checkpoint = Path::from("d/_delta_log/00000000000000000001.checkpoint.parquet");
                let has_checkpoint = log.get(&checkpoint).await.is_ok();
                let deleted_v0 = log.delete(&commit(0, "second").0).await.is_ok();
                hook_ok_clone.store(has_checkpoint && deleted_v0, Ordering::SeqCst);
            }
        }
    })?;
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    assert!(
        hook_ok.load(Ordering::SeqCst),
        "hook must have replaced d with id `second`, written v1 checkpoint, and deleted v0"
    );
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "replaced table with newer checkpoint must fail",
    )?;
    assert!(
        err.to_string().contains("was replaced by another table"),
        "unexpected error: {err}"
    );

    // Deleting v0 with no newer checkpoint (empty `_delta_log/`) must fail.
    let (fixture, store) =
        Fixture::try_new_with_delta_commit(initial_commit("first", false)).await?;
    let log = Arc::clone(&store);
    fixture.on_request("t", async move {
        let _ = log.delete(&commit(0, "first").0).await;
    })?;
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "missing log without newer checkpoint must fail",
    )?;
    assert!(
        err.to_string().contains("was replaced by another table"),
        "unexpected error: {err}"
    );
    Ok(())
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

fn delta_commit_base_version(
    physical: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
) -> TestResult<Option<i64>> {
    let mut base_version = None;
    physical.apply(|plan| {
        if let Some(commit) = (plan.as_ref() as &dyn std::any::Any)
            .downcast_ref::<sail_delta_lake::physical_plan::DeltaCommitExec>()
        {
            base_version = commit
                .commit_context()
                .base_snapshot
                .as_ref()
                .map(|s| s.version);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(base_version)
}

#[tokio::test]
async fn test_delta_non_self_reading_writes_do_not_pin_write_target() -> TestResult {
    // Setup: two unrelated Delta tables `src` and `d` (`checkpointInterval = 1` on `d`).
    let (fixture, store) =
        Fixture::try_new_with_delta_commit(checkpointed_initial_commit("dst-id")).await?;
    let src_schema = r#"{\"type\":\"struct\",\"fields\":[{\"name\":\"k\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},{\"name\":\"v\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}"#;
    let src_v0 = (
        Path::from(format!("src/_delta_log/{:020}.json", 0)),
        format!(
            r#"{{"protocol":{{"minReaderVersion":1,"minWriterVersion":4}}}}
{{"metaData":{{"id":"src-id","format":{{"provider":"parquet","options":{{}}}},"schemaString":"{src_schema}","partitionColumns":[],"configuration":{{}}}}}}
"#
        ),
    );
    put(&store, src_v0).await?;
    let mut src_options = create_table_options(&["k", "v"]);
    src_options.format = "delta".to_string();
    src_options.location = Some("memory:///src/".to_string());
    fixture
        .session
        .extension::<CatalogManager>()?
        .create_table(&["src"], src_options)
        .await?;
    run_sql_collect(&fixture.session, "INSERT INTO src VALUES (7, 70)")
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;

    // Case 1: Non-self-reading INSERT OVERWRITE d SELECT ... FROM src must not pin `d` during
    // infer_metadata. A concurrent commit + checkpoint + v0 log cleanup between logical and
    // physical planning must open `d` fresh at v1 instead of failing on deleted v0.
    let sql = "INSERT OVERWRITE d SELECT k, v FROM src UNION ALL SELECT 2 AS k, 20 AS v";
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    run_sql_collect(&fixture.session, "INSERT INTO d VALUES (9, 90)")
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    let checkpoint = Path::from("d/_delta_log/00000000000000000001.checkpoint.parquet");
    assert!(
        store.get(&checkpoint).await.is_ok(),
        "expected v1 checkpoint on d"
    );
    store.delete(&commit(0, "dst-id").0).await?;
    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    assert_eq!(delta_commit_base_version(&physical)?, Some(1));

    // Case 2: Non-self-reading append with txnAppId/txnVersion after reading unrelated `src`
    // must open `d` fresh and idempotently skip when the same app/version commits between
    // logical and physical planning.
    let make_txn_write = |query: &str| -> TestResult<spec::Plan> {
        let input_query = match from_ast_statement(parse_one_statement(query)?)? {
            spec::Plan::Query(q) => q,
            _ => unreachable!(),
        };
        Ok(spec::Plan::Command(spec::CommandPlan::new(
            spec::CommandNode::Write(spec::Write {
                input: Box::new(input_query),
                source: Some("delta".to_string()),
                save_type: spec::SaveType::Table {
                    table: object_name(&["d"]),
                    save_method: spec::TableSaveMethod::SaveAsTable,
                },
                mode: Some(spec::SaveMode::Append),
                sort_columns: vec![],
                partitioning_columns: vec![],
                clustering_columns: vec![],
                bucket_by: None,
                options: vec![
                    ("txnAppId".to_string(), "app1".to_string()),
                    ("txnVersion".to_string(), "1".to_string()),
                ],
            }),
        )))
    };
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(make_txn_write("SELECT k, v FROM src")?),
    )
    .await?
    .plan;
    let concurrent_logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(make_txn_write("SELECT 88 AS k, 880 AS v")?),
    )
    .await?
    .plan;
    let concurrent_physical = Box::pin(
        fixture
            .session
            .state()
            .create_physical_plan(&concurrent_logical),
    )
    .await?;
    Box::pin(collect(
        concurrent_physical,
        fixture.session.state().task_ctx(),
    ))
    .await?;
    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    assert_eq!(
        delta_commit_base_version(&physical)?,
        None,
        "idempotent txn write must skip commit at planning time"
    );
    Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;
    let rows = collect_kv_rows(
        &run_sql_collect(&fixture.session, "SELECT k, v FROM d")
            .await
            .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?,
    )?;
    assert_eq!(rows, vec![(9, 90), (88, 880)]);

    // Case 3 & 4: Time-travel (`VERSION AS OF`) and CDF (`table_changes`) self-overwrites
    // must not pin the write target `d`.
    for sql in [
        "INSERT OVERWRITE d SELECT k, v FROM d VERSION AS OF 1",
        "INSERT OVERWRITE d SELECT k, v FROM table_changes('d', 1)",
    ] {
        let (fixture, _store) =
            Fixture::try_new_with_delta_commit(initial_commit("first", false)).await?;
        run_sql_collect(&fixture.session, "INSERT INTO d VALUES (1, 10)")
            .await
            .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
        let logical = Box::pin(
            fixture
                .resolver()
                .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
        )
        .await?
        .plan;
        run_sql_collect(&fixture.session, "INSERT INTO d VALUES (9, 90)")
            .await
            .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
        let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
        assert_eq!(
            delta_commit_base_version(&physical)?,
            Some(2),
            "expected fresh base version 2 for `{sql}`"
        );
    }
    Ok(())
}

#[tokio::test]
async fn test_delta_cdf_skips_source_cache_and_path_key_preserves_option_order() -> TestResult {
    // Case 1: Repeated `table_changes_by_path` calls must not reuse a cached TableSource
    // across a mid-planning commit.
    let (fixture, _store) =
        Fixture::try_new_with_delta_commit(initial_commit("first", false)).await?;
    run_sql_collect(&fixture.session, "INSERT INTO d VALUES (1, 10)")
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    let session = fixture.session.clone();
    let hook_ran = Arc::new(AtomicBool::new(false));
    let hook_ran_clone = Arc::clone(&hook_ran);
    fixture.on_request("t", async move {
        let ok = tokio::spawn(async move {
            run_sql_collect(&session, "INSERT INTO d VALUES (2, 20)")
                .await
                .is_ok()
        })
        .await
        .unwrap_or(false);
        hook_ran_clone.store(ok, Ordering::SeqCst);
    })?;

    let sql = "SELECT 1 AS branch, k FROM table_changes_by_path('memory:///d/', 0) UNION ALL SELECT 0 AS branch, k FROM t UNION ALL SELECT 2 AS branch, k FROM table_changes_by_path('memory:///d/', 0)";
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    assert!(hook_ran.load(Ordering::SeqCst));
    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    let batches = Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;
    let mut left_ks = Vec::new();
    let mut right_ks = Vec::new();
    for batch in &batches {
        let branches = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int32Array>()
            .ok_or("expected Int32Array for branch")?;
        let ks = batch
            .column(1)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .ok_or("expected Int64Array for k")?;
        for i in 0..batch.num_rows() {
            match branches.value(i) {
                1 => left_ks.push(ks.value(i)),
                2 => right_ks.push(ks.value(i)),
                _ => {}
            }
        }
    }
    left_ks.sort();
    right_ks.sort();
    assert_eq!(left_ks, vec![1]);
    assert_eq!(right_ks, vec![1, 2]);

    // Case 2: Repeated `readChangeFeed=true` path reads with reversed option order must
    // deterministically skip TableSource caching and observe the mid-planning commit.
    let (fixture, _store) =
        Fixture::try_new_with_delta_commit(initial_commit("first", false)).await?;
    run_sql_collect(&fixture.session, "INSERT INTO d VALUES (1, 10)")
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    let session = fixture.session.clone();
    let hook_ran = Arc::new(AtomicBool::new(false));
    let hook_ran_clone = Arc::clone(&hook_ran);
    fixture.on_request("t", async move {
        let ok = tokio::spawn(async move {
            run_sql_collect(&session, "INSERT INTO d VALUES (2, 20)")
                .await
                .is_ok()
        })
        .await
        .unwrap_or(false);
        hook_ran_clone.store(ok, Ordering::SeqCst);
    })?;
    let plan = union_all(vec![
        select(
            read_path(
                "delta",
                LOCATION,
                &[("readChangeFeed", "true"), ("startingVersion", "0")],
            ),
            &["k"],
        ),
        select(read_table(&["t"], &[]), &["k"]),
        select(
            read_path(
                "delta",
                LOCATION,
                &[("startingVersion", "0"), ("readChangeFeed", "true")],
            ),
            &["k"],
        ),
    ])?;
    let logical = Box::pin(fixture.resolver().resolve_named_plan(plan))
        .await?
        .plan;
    assert!(hook_ran.load(Ordering::SeqCst));
    let mut cdf_sources = Vec::new();
    logical.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && !scan.table_name.table().eq_ignore_ascii_case("t")
        {
            cdf_sources.push(Arc::clone(&scan.source));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(cdf_sources.len(), 2);
    assert!(
        !Arc::ptr_eq(&cdf_sources[0], &cdf_sources[1]),
        "CDF path reads must not share a cached TableSource"
    );

    // Case 3a: Identical multi-option Delta path reads share the same TableSource.
    let (fixture, _store) = Fixture::try_new_with_delta_table().await?;
    let plan = union_all(vec![
        select(
            read_path(
                "delta",
                LOCATION,
                &[("metadataAsDataRead", "false"), ("customOpt", "1")],
            ),
            &["k"],
        ),
        select(
            read_path(
                "delta",
                LOCATION,
                &[("metadataAsDataRead", "false"), ("customOpt", "1")],
            ),
            &["k"],
        ),
    ])?;
    let logical = Box::pin(fixture.resolver().resolve_named_plan(plan))
        .await?
        .plan;
    let mut plain_sources = Vec::new();
    logical.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            plain_sources.push(Arc::clone(&scan.source));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(plain_sources.len(), 2);
    assert!(
        Arc::ptr_eq(&plain_sources[0], &plain_sources[1]),
        "identical multi-option Delta path reads must share one TableSource"
    );

    // Case 3b: Reversed-order plain Delta path reads still share the pinned Delta snapshot
    // via LakeSnapshotPins without reloading the Delta log.
    let (fixture, store) = Fixture::try_new_with_delta_table().await?;
    put(&store, commit(1, "first")).await?;
    let log = Arc::clone(&store);
    fixture.on_request("t", async move {
        for version in 0..=1 {
            let _ = log.delete(&commit(version, "first").0).await;
        }
    })?;
    let plan = union_all(vec![
        select(
            read_path(
                "delta",
                LOCATION,
                &[("metadataAsDataRead", "false"), ("customOpt", "1")],
            ),
            &["k"],
        ),
        select(read_table(&["t"], &[]), &["k"]),
        select(
            read_path(
                "delta",
                LOCATION,
                &[("customOpt", "1"), ("metadataAsDataRead", "false")],
            ),
            &["k"],
        ),
    ])?;
    assert_eq!(fixture.delta_versions(plan).await?, vec![1, 1]);

    // Case 3c: Opposite-order alias options must preserve last-option-wins order without
    // colliding in LakePathSourceKey or TableSourceKey.
    let (fixture, store) = Fixture::try_new_with_delta_table().await?;
    put(&store, commit(1, "first")).await?;
    let path_plan = union_all(vec![
        select(
            read_path(
                "delta",
                LOCATION,
                &[("versionAsOf", "0"), ("version_as_of", "1")],
            ),
            &["k"],
        ),
        select(
            read_path(
                "delta",
                LOCATION,
                &[("version_as_of", "1"), ("versionAsOf", "0")],
            ),
            &["k"],
        ),
    ])?;
    assert_eq!(fixture.delta_versions(path_plan).await?, vec![1, 0]);

    let table_plan = union_all(vec![
        select(
            read_table(&["d"], &[("versionAsOf", "0"), ("version_as_of", "1")]),
            &["k"],
        ),
        select(
            read_table(&["d"], &[("version_as_of", "1"), ("versionAsOf", "0")]),
            &["k"],
        ),
    ])?;
    assert_eq!(fixture.delta_versions(table_plan).await?, vec![1, 0]);
    Ok(())
}

#[tokio::test]
async fn test_delta_reload_pinned_snapshot_rejects_same_id_metadata_and_protocol_change()
-> TestResult {
    let sql = "INSERT INTO d SELECT k, v FROM d UNION ALL SELECT k, v FROM t";
    let schema = r#"{\"type\":\"struct\",\"fields\":[{\"name\":\"k\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},{\"name\":\"v\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}"#;

    // Case 1: Same table ID at v0, but metadata changed (CHECK constraint added).
    let (fixture, store) =
        Fixture::try_new_with_delta_commit(initial_commit("first", false)).await?;
    let replaced_metadata = (
        Path::from(format!("d/_delta_log/{:020}.json", 0)),
        format!(
            r#"{{"protocol":{{"minReaderVersion":1,"minWriterVersion":4}}}}
{{"metaData":{{"id":"first","format":{{"provider":"parquet","options":{{}}}},"schemaString":"{schema}","partitionColumns":[],"configuration":{{"delta.enableChangeDataFeed":"true","delta.constraints.pos":"v > 0"}}}}}}
"#
        ),
    );
    fixture.commit_on_request("t", &store, vec![replaced_metadata])?;
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "same-ID metadata change at pinned version must fail",
    )?;
    let msg = err.to_string();
    assert!(
        msg.contains("was replaced by another table") && !msg.contains('('),
        "expected metadata/protocol mismatch without load error, got: {msg}"
    );

    // Case 2: Same table ID at v0, but protocol changed (minWriterVersion 4 -> 5).
    let (fixture, store) =
        Fixture::try_new_with_delta_commit(initial_commit("first", false)).await?;
    let replaced_protocol = (
        Path::from(format!("d/_delta_log/{:020}.json", 0)),
        format!(
            r#"{{"protocol":{{"minReaderVersion":1,"minWriterVersion":5}}}}
{{"metaData":{{"id":"first","format":{{"provider":"parquet","options":{{}}}},"schemaString":"{schema}","partitionColumns":[],"configuration":{{"delta.enableChangeDataFeed":"true"}}}}}}
"#
        ),
    );
    fixture.commit_on_request("t", &store, vec![replaced_protocol])?;
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "same-ID protocol change at pinned version must fail",
    )?;
    let msg = err.to_string();
    assert!(
        msg.contains("was replaced by another table") && !msg.contains('('),
        "expected metadata/protocol mismatch without load error, got: {msg}"
    );
    Ok(())
}

async fn try_new_sql_delta_table(create_sql: &str) -> TestResult<(Fixture, Arc<InMemory>)> {
    let fixture = Fixture::try_new(&[]).await?;
    let store = Arc::new(InMemory::new());
    fixture.session.runtime_env().register_object_store(
        ObjectStoreUrl::parse("memory:///")?.as_ref(),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
    );
    fixture
        .session
        .extension::<DataSourceRegistry>()?
        .register_data_source(Arc::new(DeltaLakeSource))?;
    run_sql_collect(&fixture.session, create_sql)
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    Ok((fixture, store))
}

async fn list_data_parquet_paths(store: &InMemory, prefix: &str) -> TestResult<Vec<String>> {
    let entries = store
        .list(Some(&Path::from(prefix)))
        .try_collect::<Vec<_>>()
        .await?;
    let mut paths = entries
        .into_iter()
        .map(|meta| meta.location.to_string())
        .filter(|path| path.ends_with(".parquet") && !path.contains("_delta_log/"))
        .collect::<Vec<_>>();
    paths.sort();
    Ok(paths)
}

fn make_delta_table_write_plan(
    query: &str,
    mode: spec::SaveMode,
    options: Vec<(String, String)>,
) -> TestResult<spec::Plan> {
    let input_query = match from_ast_statement(parse_one_statement(query)?)? {
        spec::Plan::Query(q) => q,
        _ => unreachable!(),
    };
    Ok(spec::Plan::Command(spec::CommandPlan::new(
        spec::CommandNode::Write(spec::Write {
            input: Box::new(input_query),
            source: Some("delta".to_string()),
            save_type: spec::SaveType::Table {
                table: object_name(&["d"]),
                save_method: spec::TableSaveMethod::SaveAsTable,
            },
            mode: Some(mode),
            sort_columns: vec![],
            partitioning_columns: vec![],
            clustering_columns: vec![],
            bucket_by: None,
            options,
        }),
    )))
}

#[tokio::test]
async fn test_delta_self_reading_writes_ignore_surviving_crc_after_log_cleanup() -> TestResult {
    let v0_json = Path::from("d/_delta_log/00000000000000000000.json");
    let v0_crc = Path::from("d/_delta_log/00000000000000000000.crc");
    let v1_json = Path::from("d/_delta_log/00000000000000000001.json");
    let v1_crc = Path::from("d/_delta_log/00000000000000000001.crc");

    // Subcase A: Self-reading INSERT INTO when 0000.json + 0001.json are deleted after v2
    // checkpoint while 0000.crc and 0001.crc survive.
    let (fixture, store) = try_new_sql_delta_table(
        "CREATE TABLE d (k BIGINT, v BIGINT) USING delta LOCATION 'memory:///d/' TBLPROPERTIES ('delta.checkpointInterval' = '2')",
    )
    .await?;
    assert!(
        store.get(&v0_crc).await.is_ok(),
        "expected CREATE TABLE to materialize v0 .crc"
    );
    let session = fixture.session.clone();
    let log = Arc::clone(&store);
    let hook_ok = Arc::new(AtomicBool::new(false));
    let hook_ok_clone = Arc::clone(&hook_ok);
    let v0_json_a = v0_json.clone();
    let v1_json_a = v1_json.clone();
    let v0_crc_a = v0_crc.clone();
    let v1_crc_a = v1_crc.clone();
    fixture.on_request("t", async move {
        let inserts_ok = tokio::spawn(async move {
            run_sql_collect(&session, "INSERT INTO d VALUES (10, 100)")
                .await
                .is_ok()
                && run_sql_collect(&session, "INSERT INTO d VALUES (20, 200)")
                    .await
                    .is_ok()
        })
        .await
        .unwrap_or(false);
        if inserts_ok {
            let has_cp = log
                .get(&Path::from(
                    "d/_delta_log/00000000000000000002.checkpoint.parquet",
                ))
                .await
                .is_ok();
            let del_v0 = log.delete(&v0_json_a).await.is_ok();
            let del_v1 = log.delete(&v1_json_a).await.is_ok();
            let keep_crc = log.get(&v0_crc_a).await.is_ok() && log.get(&v1_crc_a).await.is_ok();
            hook_ok_clone.store(has_cp && del_v0 && del_v1 && keep_crc, Ordering::SeqCst);
        }
    })?;
    let sql = "INSERT INTO d SELECT k, v FROM d UNION ALL SELECT k, v FROM t UNION ALL SELECT 2 AS k, 20 AS v";
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let pq_before = list_data_parquet_paths(&store, "d").await?;
    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    assert_eq!(delta_commit_base_version(&physical)?, Some(2));
    Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;
    assert!(
        store
            .get(&Path::from("d/_delta_log/00000000000000000003.json"))
            .await
            .is_ok(),
        "expected clean v3 commit after advancing past surviving .crc"
    );
    let rows = collect_kv_rows(
        &run_sql_collect(&fixture.session, "SELECT k, v FROM d")
            .await
            .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?,
    )?;
    assert_eq!(rows, vec![(2, 20), (10, 100), (20, 200)]);
    let pq_after = list_data_parquet_paths(&store, "d").await?;
    assert_eq!(
        pq_after.len(),
        pq_before.len() + 1,
        "expected exactly one committed Parquet file and zero orphans"
    );

    // Subcase B: Self-reading DPO (partitionOverwriteMode=dynamic) on partitioned table when
    // 0000.json is deleted after v1 checkpoint while 0000.crc survives.
    let (fixture, store) = try_new_sql_delta_table(
        "CREATE TABLE d (k BIGINT, v BIGINT) USING delta PARTITIONED BY (v) LOCATION 'memory:///d/' TBLPROPERTIES ('delta.checkpointInterval' = '1')",
    )
    .await?;
    let session = fixture.session.clone();
    let log = Arc::clone(&store);
    let hook_ok = Arc::new(AtomicBool::new(false));
    let hook_ok_clone = Arc::clone(&hook_ok);
    let v0_json_b = v0_json.clone();
    let v0_crc_b = v0_crc.clone();
    fixture.on_request("t", async move {
        let insert_ok = tokio::spawn(async move {
            run_sql_collect(&session, "INSERT INTO d VALUES (10, 1)")
                .await
                .is_ok()
        })
        .await
        .unwrap_or(false);
        if insert_ok {
            let has_cp = log
                .get(&Path::from(
                    "d/_delta_log/00000000000000000001.checkpoint.parquet",
                ))
                .await
                .is_ok();
            let del_v0 = log.delete(&v0_json_b).await.is_ok();
            let keep_crc = log.get(&v0_crc_b).await.is_ok();
            hook_ok_clone.store(has_cp && del_v0 && keep_crc, Ordering::SeqCst);
        }
    })?;
    let dpo_plan = make_delta_table_write_plan(
        "SELECT k, v FROM d UNION ALL SELECT k, 1 AS v FROM t UNION ALL SELECT 2 AS k, 1 AS v",
        spec::SaveMode::Overwrite,
        vec![("partitionOverwriteMode".to_string(), "dynamic".to_string())],
    )?;
    let logical = Box::pin(fixture.resolver().resolve_named_plan(dpo_plan))
        .await?
        .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let pq_before = list_data_parquet_paths(&store, "d").await?;
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "self-reading DPO must reject surviving .crc after v0.json cleanup at planning time",
    )?;
    assert!(
        err.to_string().contains("was replaced by another table"),
        "expected clean planning error for DPO, got: {err}"
    );
    assert_eq!(
        list_data_parquet_paths(&store, "d").await?,
        pq_before,
        "DPO planning rejection must leave zero orphan Parquet files"
    );

    // Subcase C: Self-reading INSERT OVERWRITE and replaceWhere when 0000.json is deleted
    // after v1 checkpoint while 0000.crc survives.
    for overwrite_sql in [
        "INSERT OVERWRITE d SELECT k, v FROM d UNION ALL SELECT k, v FROM t UNION ALL SELECT 2 AS k, 20 AS v",
        "INSERT INTO d REPLACE WHERE k = 1 SELECT k, v FROM d UNION ALL SELECT k, v FROM t UNION ALL SELECT 1 AS k, 20 AS v",
    ] {
        let (fixture, store) = try_new_sql_delta_table(
            "CREATE TABLE d (k BIGINT, v BIGINT) USING delta LOCATION 'memory:///d/' TBLPROPERTIES ('delta.checkpointInterval' = '1')",
        )
        .await?;
        let session = fixture.session.clone();
        let log = Arc::clone(&store);
        let hook_ok = Arc::new(AtomicBool::new(false));
        let hook_ok_clone = Arc::clone(&hook_ok);
        let v0_json_c = v0_json.clone();
        let v0_crc_c = v0_crc.clone();
        fixture.on_request("t", async move {
            let insert_ok = tokio::spawn(async move {
                run_sql_collect(&session, "INSERT INTO d VALUES (1, 10)")
                    .await
                    .is_ok()
            })
            .await
            .unwrap_or(false);
            if insert_ok {
                let has_cp = log
                    .get(&Path::from(
                        "d/_delta_log/00000000000000000001.checkpoint.parquet",
                    ))
                    .await
                    .is_ok();
                let del_v0 = log.delete(&v0_json_c).await.is_ok();
                let keep_crc = log.get(&v0_crc_c).await.is_ok();
                hook_ok_clone.store(has_cp && del_v0 && keep_crc, Ordering::SeqCst);
            }
        })?;
        let logical = Box::pin(
            fixture
                .resolver()
                .resolve_named_plan(from_ast_statement(parse_one_statement(overwrite_sql)?)?),
        )
        .await?
        .plan;
        assert!(hook_ok.load(Ordering::SeqCst));
        let pq_before = list_data_parquet_paths(&store, "d").await?;
        let err = require_err(
            Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
            "self-reading overwrite must reject surviving .crc after v0.json cleanup",
        )?;
        assert!(
            matches!(err, datafusion_common::DataFusionError::Plan(_))
                && err.to_string().contains("was replaced by another table"),
            "expected DataFusionError::Plan with clean message for `{overwrite_sql}`, got: {err}"
        );
        assert_eq!(
            list_data_parquet_paths(&store, "d").await?,
            pq_before,
            "overwrite planning rejection must leave zero orphan Parquet files"
        );
    }

    // Subcase D: Empty log with only stray 0000.crc surviving (no newer checkpoint).
    let (fixture, store) = try_new_sql_delta_table(
        "CREATE TABLE d (k BIGINT, v BIGINT) USING delta LOCATION 'memory:///d/'",
    )
    .await?;
    let log = Arc::clone(&store);
    let hook_ok = Arc::new(AtomicBool::new(false));
    let hook_ok_clone = Arc::clone(&hook_ok);
    let v0_json_d = v0_json.clone();
    let v0_crc_d = v0_crc.clone();
    fixture.on_request("t", async move {
        let del_v0 = log.delete(&v0_json_d).await.is_ok();
        let keep_crc = log.get(&v0_crc_d).await.is_ok();
        hook_ok_clone.store(del_v0 && keep_crc, Ordering::SeqCst);
    })?;
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let pq_before = list_data_parquet_paths(&store, "d").await?;
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "empty log with stray 0000.crc must fail at planning time",
    )?;
    assert!(
        err.to_string().contains("was replaced by another table"),
        "expected clean planning error for stray .crc, got: {err}"
    );
    assert_eq!(list_data_parquet_paths(&store, "d").await?, pq_before);

    // Subcase E: Stale 0000.crc matching pinned table while 0000.json is replaced in place.
    let (fixture, store) = try_new_sql_delta_table(
        "CREATE TABLE d (k BIGINT, v BIGINT) USING delta LOCATION 'memory:///d/'",
    )
    .await?;
    assert!(store.get(&v0_crc).await.is_ok());
    fixture.commit_on_request("t", &store, vec![initial_commit("replaced-id", false)])?;
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "stale 0000.crc must not mask in-place replacement of 0000.json",
    )?;
    let msg = err.to_string();
    assert!(
        msg.contains("was replaced by another table") && !msg.contains('('),
        "expected clean Mismatched error without load cause, got: {msg}"
    );
    Ok(())
}

#[tokio::test]
async fn test_delta_self_reading_insert_handles_intervening_commit_gap_before_checkpoint()
-> TestResult {
    let v0_json = Path::from("d/_delta_log/00000000000000000000.json");
    let v1_json = Path::from("d/_delta_log/00000000000000000001.json");
    let v2_cp = Path::from("d/_delta_log/00000000000000000002.checkpoint.parquet");
    let sql = "INSERT INTO d SELECT k, v FROM d UNION ALL SELECT k, v FROM t UNION ALL SELECT 2 AS k, 20 AS v";

    // Subcase A: Plain self-reading INSERT INTO with v0.json intact, v1.json deleted, and
    // v2.checkpoint.parquet present (unchanged metadata/protocol). Must advance to v2 and commit v3.
    let (fixture, store) = try_new_sql_delta_table(
        "CREATE TABLE d (k BIGINT, v BIGINT) USING delta LOCATION 'memory:///d/' TBLPROPERTIES ('delta.checkpointInterval' = '2')",
    )
    .await?;
    let session = fixture.session.clone();
    let log = Arc::clone(&store);
    let hook_ok = Arc::new(AtomicBool::new(false));
    let hook_ok_clone = Arc::clone(&hook_ok);
    let v0_a = v0_json.clone();
    let v1_a = v1_json.clone();
    let v2_cp_a = v2_cp.clone();
    fixture.on_request("t", async move {
        let inserts_ok = tokio::spawn(async move {
            run_sql_collect(&session, "INSERT INTO d VALUES (10, 100)")
                .await
                .is_ok()
                && run_sql_collect(&session, "INSERT INTO d VALUES (20, 200)")
                    .await
                    .is_ok()
        })
        .await
        .unwrap_or(false);
        if inserts_ok {
            let has_cp = log.get(&v2_cp_a).await.is_ok();
            let del_v1 = log.delete(&v1_a).await.is_ok();
            let keep_v0 = log.get(&v0_a).await.is_ok();
            hook_ok_clone.store(has_cp && del_v1 && keep_v0, Ordering::SeqCst);
        }
    })?;
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let pq_before = list_data_parquet_paths(&store, "d").await?;
    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    assert_eq!(delta_commit_base_version(&physical)?, Some(2));
    Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;
    assert!(
        store
            .get(&Path::from("d/_delta_log/00000000000000000003.json"))
            .await
            .is_ok()
    );
    let rows = collect_kv_rows(
        &run_sql_collect(&fixture.session, "SELECT k, v FROM d")
            .await
            .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?,
    )?;
    assert_eq!(rows, vec![(2, 20), (10, 100), (20, 200)]);
    let pq_after = list_data_parquet_paths(&store, "d").await?;
    assert_eq!(pq_after.len(), pq_before.len() + 1);

    // Subcase B: Self-reading INSERT INTO with txnAppId/txnVersion (not yet executed) when
    // v1.json is deleted while v0.json remains intact. Must fail cleanly at planning time.
    let (fixture, store) = try_new_sql_delta_table(
        "CREATE TABLE d (k BIGINT, v BIGINT) USING delta LOCATION 'memory:///d/' TBLPROPERTIES ('delta.checkpointInterval' = '2')",
    )
    .await?;
    let session = fixture.session.clone();
    let log = Arc::clone(&store);
    let hook_ok = Arc::new(AtomicBool::new(false));
    let hook_ok_clone = Arc::clone(&hook_ok);
    let v0_b = v0_json.clone();
    let v1_b = v1_json.clone();
    let v2_cp_b = v2_cp.clone();
    fixture.on_request("t", async move {
        let inserts_ok = tokio::spawn(async move {
            run_sql_collect(&session, "INSERT INTO d VALUES (10, 100)")
                .await
                .is_ok()
                && run_sql_collect(&session, "INSERT INTO d VALUES (20, 200)")
                    .await
                    .is_ok()
        })
        .await
        .unwrap_or(false);
        if inserts_ok {
            let has_cp = log.get(&v2_cp_b).await.is_ok();
            let del_v1 = log.delete(&v1_b).await.is_ok();
            let keep_v0 = log.get(&v0_b).await.is_ok();
            hook_ok_clone.store(has_cp && del_v1 && keep_v0, Ordering::SeqCst);
        }
    })?;
    let txn_plan = make_delta_table_write_plan(
        "SELECT k, v FROM d UNION ALL SELECT k, v FROM t UNION ALL SELECT 2 AS k, 20 AS v",
        spec::SaveMode::Append,
        vec![
            ("txnAppId".to_string(), "app1".to_string()),
            ("txnVersion".to_string(), "1".to_string()),
        ],
    )?;
    let logical = Box::pin(fixture.resolver().resolve_named_plan(txn_plan))
        .await?
        .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let pq_before = list_data_parquet_paths(&store, "d").await?;
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "self-reading txn append must fail cleanly when intervening commit is missing",
    )?;
    assert!(
        err.to_string().contains("was replaced by another table"),
        "expected clean planning error for txn append gap, got: {err}"
    );
    assert_eq!(list_data_parquet_paths(&store, "d").await?, pq_before);

    // Subcase C: Intervening gap where v1 changed metadata (added table property) before
    // v2 checkpoint. Must fail cleanly at planning time with zero orphan Parquet files.
    let (fixture, store) = try_new_sql_delta_table(
        "CREATE TABLE d (k BIGINT, v BIGINT) USING delta LOCATION 'memory:///d/' TBLPROPERTIES ('delta.checkpointInterval' = '2')",
    )
    .await?;
    let session = fixture.session.clone();
    let log = Arc::clone(&store);
    let hook_ok = Arc::new(AtomicBool::new(false));
    let hook_ok_clone = Arc::clone(&hook_ok);
    let v0_c = v0_json.clone();
    let v1_c = v1_json.clone();
    let v2_cp_c = v2_cp.clone();
    fixture.on_request("t", async move {
        let updates_ok = tokio::spawn(async move {
            run_sql_collect(
                &session,
                "ALTER TABLE d SET TBLPROPERTIES ('custom.gap' = '1')",
            )
            .await
            .is_ok()
                && run_sql_collect(&session, "INSERT INTO d VALUES (20, 200)")
                    .await
                    .is_ok()
        })
        .await
        .unwrap_or(false);
        if updates_ok {
            let has_cp = log.get(&v2_cp_c).await.is_ok();
            let del_v1 = log.delete(&v1_c).await.is_ok();
            let keep_v0 = log.get(&v0_c).await.is_ok();
            hook_ok_clone.store(has_cp && del_v1 && keep_v0, Ordering::SeqCst);
        }
    })?;
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let pq_before = list_data_parquet_paths(&store, "d").await?;
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "intervening metadata change before checkpoint must fail at planning time",
    )?;
    assert!(
        err.to_string().contains("was replaced by another table"),
        "expected clean planning error for metadata-changed gap, got: {err}"
    );
    assert_eq!(list_data_parquet_paths(&store, "d").await?, pq_before);

    // Subcase D: Corrupted log with v0.json + v2.json + v2.crc, missing v1.json, and NO
    // v2 checkpoint. Authoritative latest reload must ignore v2.crc and fail cleanly.
    let (fixture, store) = try_new_sql_delta_table(
        "CREATE TABLE d (k BIGINT, v BIGINT) USING delta LOCATION 'memory:///d/' TBLPROPERTIES ('delta.checkpointInterval' = '10')",
    )
    .await?;
    let session = fixture.session.clone();
    let log = Arc::clone(&store);
    let hook_ok = Arc::new(AtomicBool::new(false));
    let hook_ok_clone = Arc::clone(&hook_ok);
    let v0_d = v0_json.clone();
    let v1_d = v1_json.clone();
    let v2_cp_d = v2_cp.clone();
    fixture.on_request("t", async move {
        let inserts_ok = tokio::spawn(async move {
            run_sql_collect(&session, "INSERT INTO d VALUES (10, 100)")
                .await
                .is_ok()
                && run_sql_collect(&session, "INSERT INTO d VALUES (20, 200)")
                    .await
                    .is_ok()
        })
        .await
        .unwrap_or(false);
        if inserts_ok {
            let no_cp = log.get(&v2_cp_d).await.is_err();
            let has_v2_crc = log
                .get(&Path::from("d/_delta_log/00000000000000000002.crc"))
                .await
                .is_ok();
            let del_v1 = log.delete(&v1_d).await.is_ok();
            let keep_v0 = log.get(&v0_d).await.is_ok();
            hook_ok_clone.store(no_cp && has_v2_crc && del_v1 && keep_v0, Ordering::SeqCst);
        }
    })?;
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(from_ast_statement(parse_one_statement(sql)?)?),
    )
    .await?
    .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let pq_before = list_data_parquet_paths(&store, "d").await?;
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "corrupted log without v2 checkpoint must fail cleanly even when v2.crc exists",
    )?;
    assert!(
        err.to_string().contains("was replaced by another table"),
        "expected clean planning error for corrupted log, got: {err}"
    );
    assert_eq!(list_data_parquet_paths(&store, "d").await?, pq_before);
    Ok(())
}

#[tokio::test]
async fn test_delta_self_reading_overwrites_reject_intervening_commit_gap_before_checkpoint()
-> TestResult {
    async fn setup_gap(create_sql: &str) -> TestResult<(Fixture, Arc<InMemory>, Arc<AtomicBool>)> {
        let (fixture, store) = try_new_sql_delta_table(create_sql).await?;
        let session = fixture.session.clone();
        let log = Arc::clone(&store);
        let hook_ok = Arc::new(AtomicBool::new(false));
        let hook_ok_clone = Arc::clone(&hook_ok);
        fixture.on_request("t", async move {
            let inserts_ok = tokio::spawn(async move {
                run_sql_collect(&session, "INSERT INTO d VALUES (10, 100)")
                    .await
                    .is_ok()
                    && run_sql_collect(&session, "INSERT INTO d VALUES (20, 200)")
                        .await
                        .is_ok()
            })
            .await
            .unwrap_or(false);
            if inserts_ok {
                let has_cp = log
                    .get(&Path::from(
                        "d/_delta_log/00000000000000000002.checkpoint.parquet",
                    ))
                    .await
                    .is_ok();
                let has_v2 = log
                    .get(&Path::from("d/_delta_log/00000000000000000002.json"))
                    .await
                    .is_ok();
                let del_v1 = log
                    .delete(&Path::from("d/_delta_log/00000000000000000001.json"))
                    .await
                    .is_ok();
                let keep_v0 = log
                    .get(&Path::from("d/_delta_log/00000000000000000000.json"))
                    .await
                    .is_ok();
                hook_ok_clone.store(has_cp && has_v2 && del_v1 && keep_v0, Ordering::SeqCst);
            }
        })?;
        Ok((fixture, store, hook_ok))
    }

    let unpartitioned_ddl = "CREATE TABLE d (k BIGINT, v BIGINT) USING delta LOCATION 'memory:///d/' TBLPROPERTIES ('delta.checkpointInterval' = '2')";
    let partitioned_ddl = "CREATE TABLE d (v BIGINT, k BIGINT) USING delta PARTITIONED BY (k) LOCATION 'memory:///d/' TBLPROPERTIES ('delta.checkpointInterval' = '2')";

    // Subcase A: Self-reading INSERT OVERWRITE with v0.json intact, v1.json deleted, and
    // v2.checkpoint.parquet + v2.json present must fail cleanly at planning time with 0 orphans.
    let (fixture, store, hook_ok) = setup_gap(unpartitioned_ddl).await?;
    let logical = Box::pin(fixture.resolver().resolve_named_plan(from_ast_statement(
        parse_one_statement(
            "INSERT OVERWRITE d SELECT k, v FROM d UNION ALL SELECT k, v FROM t UNION ALL SELECT 2 AS k, 20 AS v",
        )?,
    )?))
    .await?
    .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let pq_before = list_data_parquet_paths(&store, "d").await?;
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "self-reading INSERT OVERWRITE must fail cleanly on intervening commit gap",
    )?;
    assert!(
        matches!(err, datafusion_common::DataFusionError::Plan(_))
            && err.to_string().contains("was replaced by another table"),
        "expected clean DataFusionError::Plan for INSERT OVERWRITE gap, got: {err:?}"
    );
    assert_eq!(list_data_parquet_paths(&store, "d").await?, pq_before);

    // Subcase B: Self-reading replaceWhere overwrite (`PhysicalSinkMode::OverwriteIf`).
    let (fixture, store, hook_ok) = setup_gap(unpartitioned_ddl).await?;
    let replace_where_plan = make_delta_table_write_plan(
        "SELECT k, v FROM d UNION ALL SELECT k, v FROM t UNION ALL SELECT 2 AS k, 20 AS v",
        spec::SaveMode::Overwrite,
        vec![("replaceWhere".to_string(), "k = 2".to_string())],
    )?;
    let logical = Box::pin(fixture.resolver().resolve_named_plan(replace_where_plan))
        .await?
        .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let pq_before = list_data_parquet_paths(&store, "d").await?;
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "self-reading replaceWhere overwrite must fail cleanly on intervening commit gap",
    )?;
    assert!(
        matches!(err, datafusion_common::DataFusionError::Plan(_))
            && err.to_string().contains("was replaced by another table"),
        "expected clean DataFusionError::Plan for replaceWhere gap, got: {err:?}"
    );
    assert_eq!(list_data_parquet_paths(&store, "d").await?, pq_before);

    // Subcase C: Self-reading dynamic partition overwrite (`PhysicalSinkMode::OverwritePartitions`).
    let (fixture, store, hook_ok) = setup_gap(partitioned_ddl).await?;
    let dpo_plan = make_delta_table_write_plan(
        "SELECT v, k FROM d UNION ALL SELECT v, k FROM t UNION ALL SELECT 20 AS v, 2 AS k",
        spec::SaveMode::Overwrite,
        vec![("partitionOverwriteMode".to_string(), "dynamic".to_string())],
    )?;
    let logical = Box::pin(fixture.resolver().resolve_named_plan(dpo_plan))
        .await?
        .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let pq_before = list_data_parquet_paths(&store, "d").await?;
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "self-reading dynamic partition overwrite must fail cleanly on intervening commit gap",
    )?;
    assert!(
        matches!(err, datafusion_common::DataFusionError::Plan(_))
            && err.to_string().contains("was replaced by another table"),
        "expected clean DataFusionError::Plan for DPO gap, got: {err:?}"
    );
    assert_eq!(list_data_parquet_paths(&store, "d").await?, pq_before);

    // Subcase D & E: ErrorIfExists and IgnoreIfExists path writes skip the contiguity check
    // because they exit early without writing or committing.
    let make_path_write = |mode: spec::SaveMode| -> TestResult<spec::Plan> {
        let input_query = match from_ast_statement(parse_one_statement(
            "SELECT k, v FROM d UNION ALL SELECT k, v FROM t UNION ALL SELECT 2 AS k, 20 AS v",
        )?)? {
            spec::Plan::Query(q) => q,
            _ => unreachable!(),
        };
        Ok(spec::Plan::Command(spec::CommandPlan::new(
            spec::CommandNode::Write(spec::Write {
                input: Box::new(input_query),
                source: Some("delta".to_string()),
                save_type: spec::SaveType::Path(LOCATION.to_string()),
                mode: Some(mode),
                sort_columns: vec![],
                partitioning_columns: vec![],
                clustering_columns: vec![],
                bucket_by: None,
                options: vec![],
            }),
        )))
    };

    let (fixture, store, hook_ok) = setup_gap(unpartitioned_ddl).await?;
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(make_path_write(spec::SaveMode::ErrorIfExists)?),
    )
    .await?
    .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let pq_before = list_data_parquet_paths(&store, "d").await?;
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "ErrorIfExists must fail with table-already-exists",
    )?;
    assert!(
        matches!(err, datafusion_common::DataFusionError::Plan(_))
            && err.to_string().contains("Delta table already exists"),
        "expected table-already-exists Plan error for ErrorIfExists, got: {err:?}"
    );
    assert_eq!(list_data_parquet_paths(&store, "d").await?, pq_before);

    let (fixture, store, hook_ok) = setup_gap(unpartitioned_ddl).await?;
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(make_path_write(spec::SaveMode::IgnoreIfExists)?),
    )
    .await?
    .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let pq_before = list_data_parquet_paths(&store, "d").await?;
    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    assert_eq!(delta_commit_base_version(&physical)?, None);
    assert_eq!(list_data_parquet_paths(&store, "d").await?, pq_before);
    Ok(())
}

async fn poison_crc(store: &InMemory, path: &Path) -> TestResult {
    let text = String::from_utf8(store.get(path).await?.bytes().await?.to_vec())?;
    let poisoned = if text.contains("\"configuration\":{}") {
        text.replacen(
            "\"configuration\":{}",
            "\"configuration\":{\"sail.poisoned\":\"true\"}",
            1,
        )
    } else {
        text.replacen(
            "\"configuration\":{",
            "\"configuration\":{\"sail.poisoned\":\"true\",",
            1,
        )
    };
    assert_ne!(poisoned, text, "expected metadata configuration in {path}");
    store.put(path, poisoned.into()).await?;
    Ok(())
}

fn make_delta_path_write_plan(
    input_query: spec::QueryPlan,
    mode: spec::SaveMode,
    options: Vec<(String, String)>,
) -> spec::Plan {
    spec::Plan::Command(spec::CommandPlan::new(spec::CommandNode::Write(
        spec::Write {
            input: Box::new(input_query),
            source: Some("delta".to_string()),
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

fn parse_query_plan(sql: &str) -> TestResult<spec::QueryPlan> {
    match from_ast_statement(parse_one_statement(sql)?)? {
        spec::Plan::Query(q) => Ok(q),
        _ => Err(format!("expected query plan for: {sql}").into()),
    }
}

async fn query_kv_rows(session: &SessionContext, sql: &str) -> TestResult<Vec<(i64, i64)>> {
    let batches = Box::pin(run_sql_collect(session, sql))
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    collect_kv_rows(&batches)
}

fn optimize_sail_physical_plan(
    session: &SessionContext,
    mut plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
) -> TestResult<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
    let state = session.state();
    let config = state.config_options();
    for rule in sail_physical_optimizer::get_physical_optimizers(Default::default()) {
        plan = rule.optimize(plan, config)?;
    }
    Ok(plan)
}

#[tokio::test]
async fn test_delta_pinned_metadata_as_data_read_ignores_poisoned_crc() -> TestResult {
    let ddl = "CREATE TABLE d (k BIGINT, v BIGINT) USING delta LOCATION 'memory:///d/'";
    let v0_crc = Path::from("d/_delta_log/00000000000000000000.crc");
    let v1_crc = Path::from("d/_delta_log/00000000000000000001.crc");

    let make_metadata_join = || {
        read(spec::QueryPlan::new(spec::QueryNode::Join(spec::Join {
            left: Box::new(read_table(&["d"], &[("metadataAsDataRead", "true")])),
            right: Box::new(read_table(&["d"], &[])),
            join_type: spec::JoinType::Inner,
            join_criteria: Some(spec::JoinCriteria::Using(vec![spec::Identifier::from("k")])),
            join_data_type: None,
        })))
    };

    // Subcase A: exact poisoned 0000.crc at v0.
    let (fixture, store) = try_new_sql_delta_table(ddl).await?;
    poison_crc(&store, &v0_crc).await?;
    let logical = Box::pin(fixture.resolver().resolve_named_plan(make_metadata_join()))
        .await?
        .plan;
    let mut versions = Vec::new();
    collect_delta_versions(&logical, &mut versions)?;
    assert_eq!(versions, vec![0, 0]);
    let physical = optimize_sail_physical_plan(
        &fixture.session,
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await?,
    )?;
    Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;

    // Subcase A2: metadataAsDataRead=true -> self-reading path append with exact poisoned 0000.crc.
    let (fixture, store) = try_new_sql_delta_table(ddl).await?;
    poison_crc(&store, &v0_crc).await?;
    let append_input = union_plan(
        read_table(&["d"], &[("metadataAsDataRead", "true")]),
        parse_query_plan("SELECT 1 AS k, 10 AS v")?,
    );
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(make_delta_path_write_plan(
                append_input,
                spec::SaveMode::Append,
                vec![],
            )),
    )
    .await?
    .plan;
    let physical = optimize_sail_physical_plan(
        &fixture.session,
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await?,
    )?;
    assert_eq!(delta_commit_base_version(&physical)?, Some(0));
    Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;
    assert_eq!(
        query_kv_rows(&fixture.session, "SELECT k, v FROM d ORDER BY k").await?,
        vec![(1, 10)]
    );

    // Subcase B: older poisoned 0000.crc + valid 0001.json (no 0001.crc).
    let (fixture, store) = try_new_sql_delta_table(ddl).await?;
    run_sql_collect(&fixture.session, "INSERT INTO d VALUES (1, 10)")
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    let _ = store.delete(&v1_crc).await;
    poison_crc(&store, &v0_crc).await?;
    let logical = Box::pin(fixture.resolver().resolve_named_plan(make_metadata_join()))
        .await?
        .plan;
    let mut versions = Vec::new();
    collect_delta_versions(&logical, &mut versions)?;
    assert_eq!(versions, vec![1, 1]);
    let physical = optimize_sail_physical_plan(
        &fixture.session,
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await?,
    )?;
    Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;

    // Subcase B2: metadataAsDataRead=true -> self-reading append with older poisoned 0000.crc.
    let append_input = union_plan(
        read_table(&["d"], &[("metadataAsDataRead", "true")]),
        parse_query_plan("SELECT 2 AS k, 20 AS v")?,
    );
    let logical = Box::pin(
        fixture
            .resolver()
            .resolve_named_plan(make_delta_path_write_plan(
                append_input,
                spec::SaveMode::Append,
                vec![],
            )),
    )
    .await?
    .plan;
    let physical = optimize_sail_physical_plan(
        &fixture.session,
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await?,
    )?;
    assert_eq!(delta_commit_base_version(&physical)?, Some(1));
    Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;
    assert_eq!(
        query_kv_rows(&fixture.session, "SELECT k, v FROM d ORDER BY k").await?,
        vec![(1, 10), (1, 10), (2, 20)]
    );
    Ok(())
}

#[tokio::test]
async fn test_delta_non_committing_write_modes_bypass_snapshot_pins() -> TestResult {
    let checkpointed_ddl = "CREATE TABLE d (k BIGINT, v BIGINT) USING delta \
        LOCATION 'memory:///d/' TBLPROPERTIES ('delta.checkpointInterval' = '1')";
    let self_read_sql =
        "SELECT k, v FROM d UNION ALL SELECT k, v FROM t UNION ALL SELECT 2 AS k, 20 AS v";
    let v0_json = Path::from("d/_delta_log/00000000000000000000.json");
    let v0_crc = Path::from("d/_delta_log/00000000000000000000.crc");
    let v1_json = Path::from("d/_delta_log/00000000000000000001.json");
    let v1_crc = Path::from("d/_delta_log/00000000000000000001.crc");
    let v1_cp = Path::from("d/_delta_log/00000000000000000001.checkpoint.parquet");
    let v2_cp = Path::from("d/_delta_log/00000000000000000002.checkpoint.parquet");

    // Helper: set up a table where mid-statement hook commits v1 + checkpoint and deletes v0.
    let setup_checkpoint_cleanup = || async {
        let (fixture, store) = try_new_sql_delta_table(checkpointed_ddl).await?;
        let session = fixture.session.clone();
        let log = Arc::clone(&store);
        let hook_ok = Arc::new(AtomicBool::new(false));
        let hook_ok_clone = Arc::clone(&hook_ok);
        let v0_json_c = v0_json.clone();
        let v0_crc_c = v0_crc.clone();
        let v1_cp_c = v1_cp.clone();
        fixture.on_request("t", async move {
            let ok = tokio::spawn(async move {
                run_sql_collect(&session, "INSERT INTO d VALUES (10, 100)")
                    .await
                    .is_ok()
            })
            .await
            .unwrap_or(false);
            let has_cp = log.get(&v1_cp_c).await.is_ok();
            let del_v0 = log.delete(&v0_json_c).await.is_ok();
            let _ = log.delete(&v0_crc_c).await;
            hook_ok_clone.store(ok && has_cp && del_v0, Ordering::SeqCst);
        })?;
        Ok::<_, Box<dyn std::error::Error>>((fixture, store, hook_ok))
    };

    // Scenario 1: Checkpoint cleanup removes pinned v0 (same table at v1).
    // 1a: path IgnoreIfExists -> EmptyExec no-op.
    let (fixture, store, hook_ok) = setup_checkpoint_cleanup().await?;
    let plan = make_delta_path_write_plan(
        parse_query_plan(self_read_sql)?,
        spec::SaveMode::IgnoreIfExists,
        vec![],
    );
    let logical = Box::pin(fixture.resolver().resolve_named_plan(plan))
        .await?
        .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let pq_before = list_data_parquet_paths(&store, "d").await?;
    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    assert_eq!(delta_commit_base_version(&physical)?, None);
    Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;
    assert_eq!(list_data_parquet_paths(&store, "d").await?, pq_before);
    assert_eq!(
        query_kv_rows(&fixture.session, "SELECT k, v FROM d ORDER BY k").await?,
        vec![(10, 100)]
    );

    // 1b: path ErrorIfExists -> Delta table already exists.
    let (fixture, store, hook_ok) = setup_checkpoint_cleanup().await?;
    let plan = make_delta_path_write_plan(
        parse_query_plan(self_read_sql)?,
        spec::SaveMode::ErrorIfExists,
        vec![],
    );
    let logical = Box::pin(fixture.resolver().resolve_named_plan(plan))
        .await?
        .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let pq_before = list_data_parquet_paths(&store, "d").await?;
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "path ErrorIfExists must fail with Delta table already exists after v0 cleanup",
    )?;
    assert!(
        err.to_string().contains("Delta table already exists"),
        "expected already-exists error, got: {err}"
    );
    assert_eq!(list_data_parquet_paths(&store, "d").await?, pq_before);

    // 1c: saveAsTable(mode="error") -> Delta table already exists.
    let (fixture, store, hook_ok) = setup_checkpoint_cleanup().await?;
    let plan = make_delta_table_write_plan(self_read_sql, spec::SaveMode::ErrorIfExists, vec![])?;
    let logical = Box::pin(fixture.resolver().resolve_named_plan(plan))
        .await?
        .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let pq_before = list_data_parquet_paths(&store, "d").await?;
    let err = require_err(
        Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
        "saveAsTable(error) must fail with Delta table already exists after v0 cleanup",
    )?;
    assert!(
        err.to_string().contains("Delta table already exists"),
        "expected already-exists error, got: {err}"
    );
    assert_eq!(list_data_parquet_paths(&store, "d").await?, pq_before);

    // Scenario 2: _delta_log recreated at target path.
    let setup_recreated_log = || async {
        let (fixture, store) = try_new_sql_delta_table(checkpointed_ddl).await?;
        let log = Arc::clone(&store);
        let hook_ok = Arc::new(AtomicBool::new(false));
        let hook_ok_clone = Arc::clone(&hook_ok);
        let v0_json_c = v0_json.clone();
        let v0_crc_c = v0_crc.clone();
        fixture.on_request("t", async move {
            let _ = log.delete(&v0_json_c).await;
            let _ = log.delete(&v0_crc_c).await;
            let ok = put(&log, initial_commit("recreated-id", false))
                .await
                .is_ok();
            hook_ok_clone.store(ok, Ordering::SeqCst);
        })?;
        Ok::<_, Box<dyn std::error::Error>>((fixture, store, hook_ok))
    };

    let (fixture, store, hook_ok) = setup_recreated_log().await?;
    let plan = make_delta_path_write_plan(
        parse_query_plan(self_read_sql)?,
        spec::SaveMode::IgnoreIfExists,
        vec![],
    );
    let logical = Box::pin(fixture.resolver().resolve_named_plan(plan))
        .await?
        .plan;
    assert!(hook_ok.load(Ordering::SeqCst));
    let pq_before = list_data_parquet_paths(&store, "d").await?;
    let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
    assert_eq!(delta_commit_base_version(&physical)?, None);
    Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;
    assert_eq!(list_data_parquet_paths(&store, "d").await?, pq_before);

    for plan in [
        make_delta_path_write_plan(
            parse_query_plan(self_read_sql)?,
            spec::SaveMode::ErrorIfExists,
            vec![],
        ),
        make_delta_table_write_plan(self_read_sql, spec::SaveMode::ErrorIfExists, vec![])?,
    ] {
        let (fixture, store, hook_ok) = setup_recreated_log().await?;
        let logical = Box::pin(fixture.resolver().resolve_named_plan(plan))
            .await?
            .plan;
        assert!(hook_ok.load(Ordering::SeqCst));
        let pq_before = list_data_parquet_paths(&store, "d").await?;
        let err = require_err(
            Box::pin(fixture.session.state().create_physical_plan(&logical)).await,
            "ErrorIfExists must fail with Delta table already exists on recreated log",
        )?;
        assert!(
            err.to_string().contains("Delta table already exists"),
            "expected already-exists error, got: {err}"
        );
        assert_eq!(list_data_parquet_paths(&store, "d").await?, pq_before);
    }

    // Scenario 3: Mid-planning dropped table (entire _delta_log deleted after read pins v0).
    for mode in [
        spec::SaveMode::IgnoreIfExists,
        spec::SaveMode::ErrorIfExists,
    ] {
        let (fixture, store) = try_new_sql_delta_table(checkpointed_ddl).await?;
        let log = Arc::clone(&store);
        let hook_ok = Arc::new(AtomicBool::new(false));
        let hook_ok_clone = Arc::clone(&hook_ok);
        fixture.on_request("t", async move {
            let entries = log
                .list(Some(&Path::from("d/_delta_log")))
                .try_collect::<Vec<_>>()
                .await
                .unwrap_or_default();
            let mut all_ok = !entries.is_empty();
            for meta in entries {
                all_ok &= log.delete(&meta.location).await.is_ok();
            }
            hook_ok_clone.store(all_ok, Ordering::SeqCst);
        })?;
        let plan = make_delta_path_write_plan(parse_query_plan(self_read_sql)?, mode, vec![]);
        let logical = Box::pin(fixture.resolver().resolve_named_plan(plan))
            .await?
            .plan;
        assert!(hook_ok.load(Ordering::SeqCst));
        let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
        Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;
        assert_eq!(
            query_kv_rows(&fixture.session, "SELECT k, v FROM d ORDER BY k").await?,
            vec![(2, 20)]
        );
    }

    // Scenario 4: txnAppId/txnVersion already recorded alongside mode("error") -> idempotent EmptyExec.
    let txn_opts = owned(&[("txnAppId", "app-1"), ("txnVersion", "5")]);
    for (is_path_write, plan) in [
        (
            true,
            make_delta_path_write_plan(
                parse_query_plan(self_read_sql)?,
                spec::SaveMode::ErrorIfExists,
                txn_opts.clone(),
            ),
        ),
        (
            false,
            make_delta_table_write_plan(
                self_read_sql,
                spec::SaveMode::ErrorIfExists,
                txn_opts.clone(),
            )?,
        ),
    ] {
        let (fixture, store) = try_new_sql_delta_table(checkpointed_ddl).await?;
        let seed_plan = make_delta_path_write_plan(
            parse_query_plan("SELECT 1L AS k, 10L AS v")?,
            spec::SaveMode::Append,
            txn_opts.clone(),
        );
        let seed_logical = Box::pin(fixture.resolver().resolve_named_plan(seed_plan))
            .await?
            .plan;
        let seed_physical =
            Box::pin(fixture.session.state().create_physical_plan(&seed_logical)).await?;
        Box::pin(collect(seed_physical, fixture.session.state().task_ctx())).await?;

        let session = fixture.session.clone();
        let log = Arc::clone(&store);
        let hook_ok = Arc::new(AtomicBool::new(false));
        let hook_ok_clone = Arc::clone(&hook_ok);
        let v0_json_c = v0_json.clone();
        let v0_crc_c = v0_crc.clone();
        let v1_json_c = v1_json.clone();
        let v1_crc_c = v1_crc.clone();
        let v2_cp_c = v2_cp.clone();
        fixture.on_request("t", async move {
            let ok = tokio::spawn(async move {
                run_sql_collect(&session, "INSERT INTO d VALUES (10, 100)")
                    .await
                    .is_ok()
            })
            .await
            .unwrap_or(false);
            let has_cp = log.get(&v2_cp_c).await.is_ok();
            let del_v0 = log.delete(&v0_json_c).await.is_ok();
            let del_v1 = log.delete(&v1_json_c).await.is_ok();
            let _ = log.delete(&v0_crc_c).await;
            let _ = log.delete(&v1_crc_c).await;
            hook_ok_clone.store(ok && has_cp && del_v0 && del_v1, Ordering::SeqCst);
        })?;

        let logical = Box::pin(fixture.resolver().resolve_named_plan(plan))
            .await?
            .plan;
        assert!(hook_ok.load(Ordering::SeqCst));
        let pq_before = list_data_parquet_paths(&store, "d").await?;
        let physical = Box::pin(fixture.session.state().create_physical_plan(&logical)).await?;
        assert_eq!(delta_commit_base_version(&physical)?, None);
        if is_path_write {
            Box::pin(collect(physical, fixture.session.state().task_ctx())).await?;
        }
        assert_eq!(list_data_parquet_paths(&store, "d").await?, pq_before);
        assert_eq!(
            query_kv_rows(&fixture.session, "SELECT k, v FROM d ORDER BY k").await?,
            vec![(1, 10), (10, 100)]
        );
    }
    Ok(())
}
