// SPDX-License-Identifier: Apache-2.0

//! Sail publication-race tests with deterministic storage barriers.
//! Cover immutable metadata versions, stale-base rejection, cancellation, and codec lag.
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::TryStreamExt;
use object_store::ObjectStoreExt;
use object_store::path::Path;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use sail_catalog::manager::{CatalogManager, CatalogManagerOptions};
use sail_catalog::provider::{
    CatalogProvider, CreateTableColumnOptions, CreateTableMode, CreateTableOptions, Namespace,
};
use sail_catalog_memory::MemoryCatalogProvider;
use sail_common_datafusion::lakesource::{LakeSource, LakeSourceAlterTableOperation};
use tokio::time::{Duration, timeout};
use url::Url;

use super::SnapshotUpdateKind;
use super::bootstrap::{
    NewTableMetadataStyle, bootstrap_empty_table_metadata, bootstrap_new_table_with_style,
};
use super::replacement::{commit_replacement, prepare_replacement};
use super::replacement_test_support::{ReplacementFault, ReplacementStore};
use crate::catalog_support::commit::IcebergCatalogCommitCoordinator;
use crate::datasource::type_converter::arrow_schema_to_iceberg;
use crate::io::StoreContext;
use crate::lake_source::IcebergLakeSource;
use crate::physical_plan::action_schema::{
    CommitMeta, encode_add_data_files, encode_commit_meta, iceberg_action_schema,
};
use crate::physical_plan::commit::IcebergCommitInfo;
use crate::physical_plan::commit::commit_exec::IcebergCommitExec;
use crate::spec::{DataFile, PartitionSpec, TableMetadata, TableRequirement};
use crate::table::metadata_loader::{
    find_latest_metadata_file, load_metadata_file_bytes, metadata_file_version_from_path,
    table_metadata_location,
};
use crate::utils::metadata::metadata_files_for_version;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
type Operation = futures::future::BoxFuture<'static, datafusion_common::Result<()>>;
const CODEC: &str = "write.metadata.compression-codec";

#[derive(Clone, Copy, Debug)]
enum Writer {
    Append,
    Replace,
    Alter,
}

struct Fixture {
    url: Url,
    store: Arc<ReplacementStore>,
    context: StoreContext,
    task: Arc<TaskContext>,
    base: TableMetadata,
    base_file: String,
}

async fn data_file(
    store: &StoreContext,
    column: &str,
    id: i32,
    value: i64,
) -> TestResult<DataFile> {
    let field = Field::new(column, DataType::Int64, false)
        .with_metadata(HashMap::from([("PARQUET:field_id".into(), id.to_string())]));
    let schema = Arc::new(Schema::new(vec![field]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![value]))],
    )?;
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, None)?;
    writer.write(&batch)?;
    let bytes = writer.into_inner()?;
    let size = bytes.len();
    let file = format!("data/{column}-{value}.parquet");
    store
        .prefixed
        .put(&Path::from(file.clone()), Bytes::from(bytes).into())
        .await?;
    Ok(serde_json::from_value(serde_json::json!({
        "content": "DATA", "file_path": format!("memory:///table/{file}"),
        "file_format": "PARQUET", "partition": [], "record_count": 1,
        "file_size_in_bytes": size, "partition_spec_id": 0
    }))?)
}

fn commit(url: &Url, file: DataFile) -> IcebergCommitInfo {
    IcebergCommitInfo {
        snapshot_properties: Default::default(),
        table_uri: url.to_string(),
        row_count: 1,
        dynamic_partition_overwrite: false,
        action_summary: None,
        data_files: vec![file],
        delete_files: vec![],
        manifest_path: String::new(),
        manifest_list_path: String::new(),
        updates: vec![],
        requirements: vec![],
        table_properties: vec![],
        lakehouse_table: None,
        snapshot_update_kind: SnapshotUpdateKind::FastAppend,
        commit_target: Default::default(),
        schema: None,
        partition_spec: None,
    }
}

async fn append(f: &Fixture, value: i64) -> TestResult<Operation> {
    let file = data_file(&f.context, "old", 1, value).await?;
    let schema = iceberg_action_schema()?;
    let actions = datafusion::arrow::compute::concat_batches(
        &schema,
        &[
            encode_add_data_files(vec![file])?,
            encode_commit_meta(CommitMeta {
                table_uri: f.url.to_string(),
                row_count: 1,
                requirements: vec![TableRequirement::CurrentSchemaIdMatch {
                    current_schema_id: f.base.current_schema_id,
                }],
                ..Default::default()
            })?,
        ],
    )?;
    let input = MemorySourceConfig::try_new_exec(&[vec![actions]], schema, None)?;
    let exec = IcebergCommitExec::new(input, f.url.clone(), None, SnapshotUpdateKind::FastAppend);
    let task = f.task.clone();
    Ok(Box::pin(async move {
        exec.execute(0, task)?.try_collect::<Vec<_>>().await?;
        Ok(())
    }))
}

async fn fixture(codec: &str, populated: bool) -> TestResult<Fixture> {
    let url = Url::parse("memory:///table/")?;
    let store = Arc::new(ReplacementStore::new(ReplacementFault::BootstrapRace));
    store.disabled.store(true, Ordering::SeqCst);
    let context = StoreContext::new(store.clone(), &url)?;
    let session = SessionContext::new();
    session
        .runtime_env()
        .register_object_store(&url, store.clone());
    let schema = arrow_schema_to_iceberg(&Schema::new(vec![Field::new(
        "old",
        DataType::Int64,
        false,
    )]))?;
    let initial = bootstrap_empty_table_metadata(
        &url,
        &context,
        schema,
        PartitionSpec::unpartitioned_spec(),
        &[(CODEC.into(), codec.into())],
        NewTableMetadataStyle::Hadoop,
    )
    .await?;
    let mut f = Fixture {
        url,
        store,
        context,
        task: session.task_ctx(),
        base: initial.table_metadata,
        base_file: "table/metadata/v1.metadata.json".into(),
    };
    if populated {
        append(&f, 0).await?.await?;
        f.base_file = find_latest_metadata_file(&f.context.base, &f.url).await?;
        f.base = TableMetadata::from_json(
            &load_metadata_file_bytes(&f.context.base, &f.base_file).await?,
        )?;
    }
    f.store.metadata_puts.store(0, Ordering::SeqCst);
    f.store.disabled.store(false, Ordering::SeqCst);
    Ok(f)
}

async fn operation(f: &Fixture, writer: Writer, codec: &str) -> TestResult<Operation> {
    match writer {
        Writer::Append => append(f, 1).await,
        Writer::Alter => {
            let task = f.task.clone();
            let url = f.url.to_string();
            let codec = codec.to_string();
            Ok(Box::pin(async move {
                IcebergLakeSource
                    .alter_table(
                        &task,
                        &url,
                        LakeSourceAlterTableOperation::SetTableProperties {
                            changes: vec![(CODEC.into(), Some(codec))],
                            if_exists: false,
                        },
                        None,
                    )
                    .await?;
                Ok(())
            }))
        }
        Writer::Replace => {
            // Independent coordinators have independent catalog reservations, but share the path.
            let namespace = Namespace::try_from(vec!["db".to_string()])?;
            let provider = Arc::new(MemoryCatalogProvider::new(
                "memory".into(),
                namespace.clone(),
                None,
            ));
            let manager = Arc::new(CatalogManager::try_new(CatalogManagerOptions {
                catalogs: HashMap::from([(
                    "memory".into(),
                    provider.clone() as Arc<dyn CatalogProvider>,
                )]),
                default_catalog: "memory".into(),
                default_database: vec!["db".into()],
                global_temporary_database: vec!["global_temp".into()],
            })?);
            let mut options = CreateTableOptions {
                columns: vec![CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "old".into(),
                    data_type: DataType::Int64,
                    nullable: false,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                }],
                comment: None,
                constraints: vec![],
                location: Some(f.url.to_string()),
                format: "iceberg".into(),
                partition_by: vec![],
                sort_by: vec![],
                bucket_by: None,
                cluster_by: None,
                mode: CreateTableMode::CreateOrReplace,
                properties: vec![],
                is_external: true,
                is_write_precondition: true,
            };
            provider
                .create_table(&namespace, "t", options.clone())
                .await?;
            options.columns[0].name = "replacement".into();
            options.properties = vec![(CODEC.into(), codec.into())];
            let staged = manager
                .stage_table_replacement(&["t"], options)
                .await?
                .ok_or("expected staged replacement")?
                .replacement;
            let schema = Schema::new(vec![Field::new("replacement", DataType::Int64, false)]);
            let replacement = prepare_replacement(
                &f.url,
                staged,
                Some(f.base_file.clone()),
                Some(&f.base),
                &schema,
            )?;
            let field_id = replacement
                .metadata
                .current_schema()
                .ok_or("schema")?
                .fields()[0]
                .id;
            let mut commit = commit(
                &f.url,
                data_file(&f.context, "replacement", field_id, 2).await?,
            );
            commit.snapshot_update_kind = SnapshotUpdateKind::FullOverwrite;
            let task =
                SessionContext::new_with_config(SessionConfig::new().with_extension(manager))
                    .task_ctx();
            let url = f.url.clone();
            let context = f.context.clone();
            Ok(Box::pin(async move {
                commit_replacement(&task, &url, &context, replacement, &commit).await
            }))
        }
    }
}

async fn rows(context: &StoreContext, metadata: &TableMetadata) -> TestResult<Vec<i64>> {
    let entries =
        crate::table::files::collect_live_entries(context, metadata, 1, |entry| Ok(Some(entry)))
            .await?;
    let mut values = vec![];
    for entry in entries {
        let url = Url::parse(&entry.data_file.file_path)?;
        let bytes = context
            .base
            .get(&crate::utils::url_to_object_path(&url)?)
            .await?
            .bytes()
            .await?;
        for batch in ParquetRecordBatchReaderBuilder::try_new(bytes)?.build()? {
            let batch = batch?;
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("int64 column")?;
            values.extend(column.values().iter().copied());
        }
    }
    values.sort();
    Ok(values)
}

#[tokio::test]
async fn writers_from_one_base_share_a_codec_key() -> TestResult {
    for populated in [false, true] {
        for (base_codec, requested) in [
            ("none", "gzip"),
            ("gzip", "none"),
            ("none", "none"),
            ("gzip", "gzip"),
        ] {
            for (loser, winner) in [
                (Writer::Append, Writer::Replace),
                (Writer::Replace, Writer::Append),
                (Writer::Replace, Writer::Replace),
                (Writer::Append, Writer::Alter),
                (Writer::Alter, Writer::Append),
            ] {
                timeout(Duration::from_secs(20), async {
                    let f = fixture(base_codec, populated).await?;
                    let next =
                        metadata_file_version_from_path(&f.base_file).ok_or("base version")? + 1;
                    let slow = operation(&f, loser, requested).await?;
                    let fast = operation(&f, winner, requested).await?;
                    let pending = tokio::spawn(slow);
                    f.store.bootstrap_entered.wait().await;
                    fast.await?;
                    let acknowledged_file =
                        find_latest_metadata_file(&f.context.base, &f.url).await?;
                    let suffix = if base_codec == "gzip" {
                        ".gz.metadata.json"
                    } else {
                        ".metadata.json"
                    };
                    assert_eq!(acknowledged_file, format!("table/metadata/v{next}{suffix}"));
                    let acknowledged = f
                        .context
                        .base
                        .get(&Path::from(acknowledged_file.clone()))
                        .await?
                        .bytes()
                        .await?;
                    let winner_metadata = TableMetadata::from_json(
                        &load_metadata_file_bytes(&f.context.base, &acknowledged_file).await?,
                    )?;
                    let expected_rows = match winner {
                        Writer::Replace => vec![2],
                        Writer::Append if populated => vec![0, 1],
                        Writer::Append => vec![1],
                        Writer::Alter if populated => vec![0],
                        Writer::Alter => vec![],
                    };
                    assert_eq!(rows(&f.context, &winner_metadata).await?, expected_rows);
                    let expected_column = if matches!(winner, Writer::Replace) {
                        "replacement"
                    } else {
                        "old"
                    };
                    assert_eq!(
                        winner_metadata
                            .current_schema()
                            .ok_or("winner schema")?
                            .fields()[0]
                            .name,
                        expected_column
                    );
                    f.store.bootstrap_release.wait().await;
                    let result = pending.await?;
                    // Metadata-only ALTER and a compatible append may re-prepare on conflict.
                    // A replacement must not reuse old-schema outputs on a newer base.
                    let retry_ok = matches!(loser, Writer::Alter)
                        || matches!((loser, winner), (Writer::Append, Writer::Alter));
                    assert_eq!(
                        result.is_ok(),
                        retry_ok,
                        "{populated} {base_codec}->{requested} {loser:?}/{winner:?}: {result:?}"
                    );
                    let latest = find_latest_metadata_file(&f.context.base, &f.url).await?;
                    let final_metadata = TableMetadata::from_json(
                        &load_metadata_file_bytes(&f.context.base, &latest).await?,
                    )?;
                    assert_eq!(
                        f.context
                            .base
                            .get(&Path::from(acknowledged_file))
                            .await?
                            .bytes()
                            .await?,
                        acknowledged
                    );
                    assert_eq!(metadata_files_for_version(&f.context, next).await?.len(), 1);
                    assert_eq!(
                        metadata_file_version_from_path(&latest),
                        Some(next + i32::from(retry_ok))
                    );
                    assert_eq!(
                        final_metadata.current_schema(),
                        winner_metadata.current_schema()
                    );
                    if matches!((loser, winner), (Writer::Append, Writer::Alter)) {
                        let expected = if populated { vec![0, 1] } else { vec![1] };
                        assert_eq!(rows(&f.context, &final_metadata).await?, expected);
                    } else {
                        assert_eq!(
                            final_metadata.current_snapshot_id,
                            winner_metadata.current_snapshot_id
                        );
                        assert_eq!(rows(&f.context, &final_metadata).await?, expected_rows);
                    }
                    Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
                })
                .await??;
            }
        }
    }
    Ok(())
}

async fn advance_with_retention(
    f: &Fixture,
    store: Arc<dyn object_store::ObjectStore>,
    revisions: std::ops::RangeInclusive<i32>,
) -> TestResult {
    let session = SessionContext::new();
    session.runtime_env().register_object_store(&f.url, store);
    for version in revisions {
        IcebergLakeSource
            .alter_table(
                &session.task_ctx(),
                f.url.as_str(),
                LakeSourceAlterTableOperation::SetTableProperties {
                    changes: vec![
                        (
                            "write.metadata.previous-versions-max".into(),
                            Some("1".into()),
                        ),
                        (
                            "write.metadata.delete-after-commit.enabled".into(),
                            Some("true".into()),
                        ),
                        ("revision".into(), Some(version.to_string())),
                    ],
                    if_exists: false,
                },
                None,
            )
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn schema_replacement_preserves_history_until_catalog_publication() -> TestResult {
    use sail_common_datafusion::lakesource::{
        LakeSourceCreateTableColumn, LakeSourceCreateTableInfo,
    };

    let f = fixture("none", true).await?;
    f.store.disabled.store(true, Ordering::SeqCst);
    let original =
        load_metadata_file_bytes(&f.context.base, "table/metadata/v1.metadata.json").await?;
    let staged = IcebergLakeSource
        .create_table_metadata(
            &f.task,
            LakeSourceCreateTableInfo {
                path: f.url.to_string(),
                columns: vec![LakeSourceCreateTableColumn {
                    name: "replacement".into(),
                    data_type: DataType::Int64,
                    nullable: false,
                    metadata: Default::default(),
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                }],
                comment: None,
                partition_by: vec![],
                cluster_by: None,
                properties: vec![
                    ("write.metadata.previous-versions-max".into(), "1".into()),
                    (
                        "write.metadata.delete-after-commit.enabled".into(),
                        "true".into(),
                    ),
                ],
                replace: true,
                lakehouse_table: None,
                delta_create: None,
            },
        )
        .await?;
    // Rejected or uncertain catalog publication drops the staged result.
    drop(staged);
    assert_eq!(metadata_files_for_version(&f.context, 3).await?.len(), 1);
    assert_eq!(
        load_metadata_file_bytes(&f.context.base, "table/metadata/v1.metadata.json").await?,
        original
    );
    Ok(())
}

#[tokio::test]
async fn stale_hadoop_hint_preserves_the_chain_to_the_latest_version() -> TestResult {
    use crate::io::test_store::{PutFault, TestStore};

    let f = fixture("none", false).await?;
    let mut store = TestStore::new(Arc::new(f.store.inner.clone()));
    store.fault = Some(("version-hint.text".into(), PutFault::Reject));
    advance_with_retention(&f, Arc::new(store), 2..=4).await?;
    let hint = f
        .context
        .prefixed
        .get(&Path::from("metadata/version-hint.text"))
        .await?
        .bytes()
        .await?;
    assert_eq!(hint.as_ref(), b"1");
    for version in 1..=4 {
        assert_eq!(
            metadata_files_for_version(&f.context, version).await?.len(),
            1
        );
    }
    let latest = find_latest_metadata_file(&f.context.base, &f.url).await?;
    let metadata =
        TableMetadata::from_json(&load_metadata_file_bytes(&f.context.base, &latest).await?)?;
    assert_eq!(metadata.metadata_log.len(), 1);
    assert_eq!(metadata.properties["revision"], "4");
    Ok(())
}

#[tokio::test]
async fn delayed_hint_cannot_point_hadoop_readers_to_an_evicted_version() -> TestResult {
    use crate::io::test_store::{PutFault, TestStore};

    let create = |lose_ack| PutFault::PauseWithoutConditionalUpdate { lose_ack };
    for (fault, missing) in [
        (PutFault::Pause, false),
        (create(false), false),
        (create(true), false),
        (create(false), true),
        (create(true), true),
    ] {
        let f = fixture("none", false).await?;
        let hint = Path::from("table/metadata/version-hint.text");
        if missing {
            f.store.inner.delete(&hint).await?;
        }
        let mut store = TestStore::new(Arc::new(f.store.inner.clone()));
        store.fault = Some(("version-hint.text".into(), fault));
        let store = Arc::new(store);
        let slow = advance_with_retention(&f, store.clone(), 2..=2);
        let fast = async {
            store.paused.notified().await;
            advance_with_retention(&f, Arc::new(f.store.inner.clone()), 3..=4).await?;
            if matches!(fault, PutFault::Pause) {
                assert!(metadata_files_for_version(&f.context, 2).await?.is_empty());
            } else {
                // The pending Create could become visible before any post-write check.
                for version in 2..=4 {
                    assert_eq!(
                        metadata_files_for_version(&f.context, version).await?.len(),
                        1
                    );
                }
                assert!(matches!(
                    f.store.inner.head(&hint).await,
                    Err(object_store::Error::NotFound { .. })
                ));
            }
            store.resume.notify_one();
            Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
        };
        timeout(Duration::from_secs(20), async {
            tokio::try_join!(slow, fast)
        })
        .await??;
        let expected = if matches!(fault, PutFault::Pause) {
            b"4"
        } else {
            b"2"
        };
        assert_eq!(
            f.store.inner.get(&hint).await?.bytes().await?.as_ref(),
            expected
        );
        // A confirmed Create, even after losing the acknowledgement, releases
        // its own reservation so the next missing hint can be published.
        f.store.inner.delete(&hint).await?;
        advance_with_retention(&f, Arc::new(f.store.inner.clone()), 5..=5).await?;
        assert_eq!(
            f.store.inner.get(&hint).await?.bytes().await?.as_ref(),
            b"5"
        );
        assert!(metadata_files_for_version(&f.context, 3).await?.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn delayed_append_cannot_publish_an_evicted_version() -> TestResult {
    timeout(Duration::from_secs(20), async {
        let f = fixture("none", false).await?;
        let pending = tokio::spawn(append(&f, 7).await?);
        f.store.bootstrap_entered.wait().await;

        // An independent writer advances v1 to v4 and evicts the paused writer's v2 key.
        advance_with_retention(&f, Arc::new(f.store.inner.clone()), 2..=4).await?;
        assert!(metadata_files_for_version(&f.context, 2).await?.is_empty());
        f.store.bootstrap_release.wait().await;
        let result = pending.await?;
        let latest = find_latest_metadata_file(&f.context.base, &f.url).await?;
        let metadata =
            TableMetadata::from_json(&load_metadata_file_bytes(&f.context.base, &latest).await?)?;
        assert_eq!(metadata.properties["revision"], "4");
        assert_eq!(rows(&f.context, &metadata).await?, Vec::<i64>::new());
        let error = result.err().ok_or("acknowledged invisible append")?;
        crate::io::test_store::assert_commit_retryability(&error, true);
        let hint = f
            .context
            .prefixed
            .get(&Path::from("metadata/version-hint.text"))
            .await?
            .bytes()
            .await?;
        assert_eq!(hint.as_ref(), b"4");
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn competing_creations_share_uncompressed_initial_key() -> TestResult {
    for (slow_codec, fast_codec) in [("none", "gzip"), ("gzip", "none"), ("gzip", "gzip")] {
        timeout(Duration::from_secs(15), async {
            let url = Url::parse("memory:///table/")?;
            let store = Arc::new(ReplacementStore::new(ReplacementFault::BootstrapRace));
            let context = StoreContext::new(store.clone(), &url)?;
            let mut slow = commit(&url, data_file(&context, "slow", 1, 1).await?);
            slow.schema = Some(arrow_schema_to_iceberg(&Schema::new(vec![Field::new(
                "slow",
                DataType::Int64,
                false,
            )]))?);
            slow.table_properties = vec![(CODEC.into(), slow_codec.into())];
            let mut fast = commit(&url, data_file(&context, "fast", 1, 2).await?);
            fast.schema = Some(arrow_schema_to_iceberg(&Schema::new(vec![Field::new(
                "fast",
                DataType::Int64,
                false,
            )]))?);
            fast.table_properties = vec![(CODEC.into(), fast_codec.into())];
            let pending = {
                let url = url.clone();
                let context = context.clone();
                tokio::spawn(async move {
                    bootstrap_new_table_with_style(
                        &url,
                        &context,
                        &slow,
                        NewTableMetadataStyle::Hadoop,
                    )
                    .await
                })
            };
            store.bootstrap_entered.wait().await;
            let winner = bootstrap_new_table_with_style(
                &url,
                &context,
                &fast,
                NewTableMetadataStyle::Hadoop,
            )
            .await?;
            assert_eq!(winner.metadata_file, "metadata/v1.metadata.json");
            let bytes = context
                .prefixed
                .get(&Path::from(winner.metadata_file.clone()))
                .await?
                .bytes()
                .await?;
            store.bootstrap_release.wait().await;
            assert!(pending.await?.is_err());
            assert_eq!(
                find_latest_metadata_file(&context.base, &url).await?,
                "table/metadata/v1.metadata.json"
            );
            assert_eq!(metadata_files_for_version(&context, 1).await?.len(), 1);
            assert_eq!(
                context
                    .prefixed
                    .get(&Path::from(winner.metadata_file))
                    .await?
                    .bytes()
                    .await?,
                bytes
            );
            assert_eq!(rows(&context, &winner.table_metadata).await?, vec![2]);
            assert_eq!(
                winner
                    .table_metadata
                    .properties
                    .get(CODEC)
                    .map(String::as_str),
                Some(fast_codec)
            );
            Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
        })
        .await??;
    }
    Ok(())
}

#[tokio::test]
async fn cancellation_after_metadata_put_retains_readable_snapshot() -> TestResult {
    timeout(Duration::from_secs(15), async {
        let url = Url::parse("memory:///table/")?;
        let store = Arc::new(ReplacementStore::new(ReplacementFault::CancelAfterPut));
        let context = StoreContext::new(store.clone(), &url)?;
        let mut info = commit(&url, data_file(&context, "id", 1, 7).await?);
        info.schema = Some(arrow_schema_to_iceberg(&Schema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]))?);
        info.table_properties = vec![(CODEC.into(), "gzip".into())];
        let pending = {
            let url = url.clone();
            let context = context.clone();
            tokio::spawn(async move {
                bootstrap_new_table_with_style(&url, &context, &info, NewTableMetadataStyle::Hadoop)
                    .await
            })
        };
        store.bootstrap_entered.wait().await;
        pending.abort();
        assert!(pending.await.is_err_and(|error| error.is_cancelled()));
        let latest = find_latest_metadata_file(&context.base, &url).await?;
        let metadata =
            TableMetadata::from_json(&load_metadata_file_bytes(&context.base, &latest).await?)?;
        assert_eq!(latest, "table/metadata/v1.metadata.json");
        assert_eq!(rows(&context, &metadata).await?, vec![7]);
        assert!(
            context
                .prefixed
                .head(&Path::from("metadata/version-hint.text"))
                .await
                .is_err()
        );
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn filesystem_commit_mirrors_its_location_from_the_current_catalog_entry() -> TestResult {
    use sail_catalog::provider::AlterTableOptions;
    use sail_common_datafusion::catalog::*;

    // Versions 1 and 2 exist. The write is planned while the catalog entry still records version
    // 1, and another commit moved the entry to version 2 before this write commits.
    let f = fixture("none", true).await?;
    f.store.disabled.store(true, Ordering::SeqCst);
    let location = |version: i32| {
        table_metadata_location(&f.url, &format!("metadata/v{version}.metadata.json"))
    };
    let namespace = Namespace::try_from(vec!["db".to_string()])?;
    let provider = Arc::new(MemoryCatalogProvider::new(
        "memory".into(),
        namespace.clone(),
        None,
    ));
    provider
        .create_table(
            &namespace,
            "t",
            CreateTableOptions {
                columns: vec![CreateTableColumnOptions {
                    metadata: Default::default(),
                    name: "old".into(),
                    data_type: DataType::Int64,
                    nullable: false,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                }],
                comment: None,
                constraints: vec![],
                location: Some(f.url.to_string()),
                format: "iceberg".into(),
                partition_by: vec![],
                sort_by: vec![],
                bucket_by: None,
                cluster_by: None,
                mode: CreateTableMode::Create,
                properties: vec![("metadata-location".into(), location(2)?)],
                is_external: true,
                is_write_precondition: false,
            },
        )
        .await?;
    let manager = Arc::new(CatalogManager::try_new(CatalogManagerOptions {
        catalogs: HashMap::from([(
            "memory".into(),
            provider.clone() as Arc<dyn CatalogProvider>,
        )]),
        default_catalog: "memory".into(),
        default_database: vec!["db".into()],
        global_temporary_database: vec!["global_temp".into()],
    })?);
    let session = SessionContext::new_with_config(SessionConfig::new().with_extension(manager));
    session
        .runtime_env()
        .register_object_store(&f.url, f.store.clone());
    let lakehouse_table = LakehouseExecutionContext::catalog_table_context(
        CatalogProviderId("memory".into()),
        vec!["memory".into(), "db".into(), "t".into()],
        CatalogTableIdentity {
            table_id: None,
            table_uri: Some(f.url.to_string()),
        },
        LakehouseOperation::Write,
        LakehouseFormat::Iceberg,
        LakehouseAuthority::PathManaged,
        ScanAuthority::ClientLakeSource,
    );
    let recorded = || async {
        let status = provider.get_table(&namespace, "t").await?;
        let TableKind::Table { properties, .. } = status.kind else {
            return Err("table entry".into());
        };
        TestResult::Ok(crate::lake_source::metadata_location_from_properties(
            &properties,
        ))
    };

    let commit = |value: i64, kind: SnapshotUpdateKind| {
        let session = &session;
        let lakehouse_table = &lakehouse_table;
        let f = &f;
        async move {
            let file = data_file(&f.context, "old", 1, value).await?;
            let schema = iceberg_action_schema()?;
            let actions = datafusion::arrow::compute::concat_batches(
                &schema,
                &[
                    encode_add_data_files(vec![file])?,
                    encode_commit_meta(CommitMeta {
                        table_uri: f.url.to_string(),
                        row_count: 1,
                        table_properties: vec![("metadata-location".into(), location(1)?)],
                        lakehouse_table: Some(lakehouse_table.clone()),
                        ..Default::default()
                    })?,
                ],
            )?;
            let input = MemorySourceConfig::try_new_exec(&[vec![actions]], schema, None)?;
            let mut exec = IcebergCommitExec::new(input, f.url.clone(), None, kind);
            if kind == SnapshotUpdateKind::RewriteDataFiles {
                exec = exec.with_removed_data_file_paths(vec![
                    "memory:///table/data/old-0.parquet".into(),
                ]);
            }
            exec.execute(0, session.task_ctx())?
                .try_collect::<Vec<_>>()
                .await?;
            TestResult::Ok(())
        }
    };

    // Each write is planned while the entry records version 1. The entry moved while the write
    // ran to an older version than the commit, and the mirror advances to the commit. Or it moved
    // to a newer version, and the mirror stays there, as it would after a newer commit published
    // first, without checking that the file exists.
    for (value, entry, committed, mirrored) in [(1, None, 3, 3), (2, Some(9), 4, 9)] {
        if let Some(entry) = entry {
            provider
                .alter_table(
                    &namespace,
                    "t",
                    AlterTableOptions::SetTableProperties {
                        properties: vec![("metadata-location".into(), location(entry)?)],
                    },
                )
                .await?;
        }
        commit(value, SnapshotUpdateKind::FastAppend).await?;

        let latest = find_latest_metadata_file(&f.context.base, &f.url).await?;
        assert_eq!(metadata_file_version_from_path(&latest), Some(committed));
        assert_eq!(recorded().await?, Some(location(mirrored)?));
    }
    let latest = find_latest_metadata_file(&f.context.base, &f.url).await?;
    let metadata =
        TableMetadata::from_json(&load_metadata_file_bytes(&f.context.base, &latest).await?)?;
    assert_eq!(rows(&f.context, &metadata).await?, vec![0, 1, 2]);

    // An entry that moved to the metadata of another table, such as a table that replaced this
    // one under the same name, or that no longer records a location although the write was
    // planned with one, is left unchanged and the commit state is unknown.
    let other = "file:///other/metadata/v1.metadata.json".to_string();
    for (value, kind, expected) in [
        (3, SnapshotUpdateKind::FastAppend, Some(other.clone())),
        (4, SnapshotUpdateKind::RewriteDataFiles, Some(other)),
        (5, SnapshotUpdateKind::FastAppend, None),
    ] {
        let replacement = match &expected {
            Some(location) => AlterTableOptions::SetTableProperties {
                properties: vec![("metadata-location".into(), location.clone())],
            },
            None => AlterTableOptions::UnsetTableProperties {
                keys: vec!["metadata-location".into()],
                if_exists: false,
            },
        };
        provider.alter_table(&namespace, "t", replacement).await?;
        let error = commit(value, kind)
            .await
            .err()
            .ok_or("commit into a replaced entry")?;
        assert!(
            error
                .to_string()
                .contains("could not update the catalog pointer"),
            "{error}"
        );
        assert_eq!(recorded().await?, expected);
    }

    // The write chose its version after it read the planned location, so an entry that still
    // records that location never records a newer commit. The commit replaces it, whether it
    // records an existing or missing newer version, a file of another table, or a file named
    // another way. An entry that moved to a newer file in the metadata directory, of either
    // naming style, stays. One that moved to an older file is replaced.
    let table = vec!["memory".to_string(), "db".to_string(), "t".to_string()];
    let task = session.task_ctx();
    let coordinator = IcebergCatalogCommitCoordinator::new(task.as_ref(), &table);
    f.context
        .base
        .put(
            &Path::from("table/metadata/v20.metadata.json"),
            Bytes::from("{}").into(),
        )
        .await?;
    let named = |version: i32| {
        table_metadata_location(
            &f.url,
            &format!("metadata/{version:05}-2b9c4f0e-7d1a-4f3e-9a51-6c0d8e2f1a3b.metadata.json"),
        )
    };
    let planned = location(5)?;
    let cases = [
        (location(20)?, None, 7, location(7)?),
        (location(30)?, None, 7, location(7)?),
        (
            "memory:///other/metadata/v40.metadata.json".to_string(),
            None,
            8,
            location(8)?,
        ),
        (named(50)?, None, 9, location(9)?),
        (location(20)?, Some(planned.clone()), 10, location(20)?),
        (location(30)?, Some(planned.clone()), 10, location(30)?),
        (named(50)?, Some(planned.clone()), 10, named(50)?),
        (location(6)?, Some(planned.clone()), 10, location(10)?),
        (named(7)?, Some(planned.clone()), 10, location(10)?),
    ];
    for (entry, planned, version, expected) in cases {
        provider
            .alter_table(
                &namespace,
                "t",
                AlterTableOptions::SetTableProperties {
                    properties: vec![("metadata-location".into(), entry.clone())],
                },
            )
            .await?;
        coordinator
            .publish_filesystem_metadata_location(
                Some(planned.as_deref().unwrap_or(&entry)),
                &location(version)?,
                5,
            )
            .await?;
        assert_eq!(recorded().await?, Some(expected), "{entry} {planned:?}");
    }
    Ok(())
}

#[tokio::test]
async fn rest_branch_rewrite_commit_uses_live_catalog_metadata_after_concurrent_main_advance()
-> TestResult {
    use std::sync::Mutex;

    use sail_catalog::error::{CatalogError, CatalogResult};
    use sail_catalog::lakehouse::{LakehouseCommitOutcome, LakehouseCommitRequest};
    use sail_catalog::provider::{
        AlterTableOptions, CreateDatabaseOptions, CreateViewOptions, DropDatabaseOptions,
        DropTableOptions, DropViewOptions,
    };
    use sail_common_datafusion::catalog::managed::METADATA_LOCATION_UNDERSCORE_KEY;
    use sail_common_datafusion::catalog::*;

    use crate::spec::catalog::TableUpdate;
    use crate::spec::{SnapshotReference, SnapshotRetention};
    use crate::table::metadata_loader::encode_metadata_file;
    use crate::wap::SnapshotCommitTarget;

    struct RestBranchCatalog {
        pointer: Mutex<String>,
        last_sequence_number: Mutex<i64>,
        commits: Mutex<Vec<(Vec<TableRequirement>, Vec<TableUpdate>)>>,
    }

    fn unsupported<T>() -> CatalogResult<T> {
        Err(CatalogError::NotSupported(
            "unused test catalog operation".into(),
        ))
    }

    #[async_trait::async_trait]
    impl sail_catalog::provider::IcebergRestPort for RestBranchCatalog {
        async fn commit_lakehouse_table(
            &self,
            _: &Namespace,
            _: &str,
            request: LakehouseCommitRequest,
        ) -> CatalogResult<LakehouseCommitOutcome> {
            let requirements: Vec<TableRequirement> = request
                .requirements
                .into_iter()
                .map(serde_json::from_value)
                .collect::<Result<_, _>>()
                .map_err(|e| CatalogError::External(e.to_string()))?;
            let updates: Vec<TableUpdate> = request
                .updates
                .into_iter()
                .map(serde_json::from_value)
                .collect::<Result<_, _>>()
                .map_err(|e| CatalogError::External(e.to_string()))?;
            let last_seq = *self
                .last_sequence_number
                .lock()
                .map_err(|_| CatalogError::External("seq lock poisoned".into()))?;
            for update in &updates {
                if let TableUpdate::AddSnapshot { snapshot } = update
                    && snapshot.sequence_number() <= last_seq
                {
                    return Ok(LakehouseCommitOutcome::Rejected {
                        message: format!(
                            "Cannot add snapshot with sequence number {} older than last sequence number {}",
                            snapshot.sequence_number(),
                            last_seq
                        ),
                    });
                }
            }
            self.commits
                .lock()
                .map_err(|_| CatalogError::External("commits lock poisoned".into()))?
                .push((requirements, updates));
            Ok(LakehouseCommitOutcome::Committed {
                context: request.context,
                payload: None,
            })
        }
    }

    #[async_trait::async_trait]
    impl CatalogProvider for RestBranchCatalog {
        fn get_name(&self) -> &str {
            "rest"
        }

        fn ports(&self) -> sail_catalog::provider::CatalogPorts<'_> {
            sail_catalog::provider::CatalogPorts {
                iceberg_rest: Some(self),
                ..Default::default()
            }
        }

        async fn get_table(&self, _: &Namespace, _: &str) -> CatalogResult<TableStatus> {
            let pointer = self
                .pointer
                .lock()
                .map_err(|_| CatalogError::External("pointer lock poisoned".into()))?
                .clone();
            Ok(TableStatus {
                catalog: Some("rest".into()),
                database: vec!["db".into()],
                name: "t".into(),
                kind: TableKind::Table {
                    columns: vec![],
                    comment: None,
                    constraints: vec![],
                    location: None,
                    format: "iceberg".into(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    properties: vec![(METADATA_LOCATION_UNDERSCORE_KEY.into(), pointer)],
                    is_external: false,
                },
                catalog_metadata: vec![],
            })
        }

        async fn create_database(
            &self,
            _: &Namespace,
            _: CreateDatabaseOptions,
        ) -> CatalogResult<DatabaseStatus> {
            unsupported()
        }
        async fn get_database(&self, _: &Namespace) -> CatalogResult<DatabaseStatus> {
            unsupported()
        }
        async fn list_databases(
            &self,
            _: Option<&Namespace>,
        ) -> CatalogResult<Vec<DatabaseStatus>> {
            unsupported()
        }
        async fn drop_database(&self, _: &Namespace, _: DropDatabaseOptions) -> CatalogResult<()> {
            unsupported()
        }
        async fn create_table(
            &self,
            _: &Namespace,
            _: &str,
            _: CreateTableOptions,
        ) -> CatalogResult<TableStatus> {
            unsupported()
        }
        async fn list_tables(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            unsupported()
        }
        async fn drop_table(
            &self,
            _: &Namespace,
            _: &str,
            _: DropTableOptions,
        ) -> CatalogResult<()> {
            unsupported()
        }
        async fn alter_table(
            &self,
            _: &Namespace,
            _: &str,
            _: AlterTableOptions,
        ) -> CatalogResult<()> {
            unsupported()
        }
        async fn create_view(
            &self,
            _: &Namespace,
            _: &str,
            _: CreateViewOptions,
        ) -> CatalogResult<TableStatus> {
            unsupported()
        }
        async fn get_view(&self, _: &Namespace, _: &str) -> CatalogResult<TableStatus> {
            unsupported()
        }
        async fn list_views(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            unsupported()
        }
        async fn drop_view(&self, _: &Namespace, _: &str, _: DropViewOptions) -> CatalogResult<()> {
            unsupported()
        }
    }

    // Create v2 with snap_1 on both `main` and branch `audit`.
    let f = fixture("none", true).await?;
    f.store.disabled.store(true, Ordering::SeqCst);
    let snap_1 = f
        .base
        .current_snapshot_id
        .ok_or("missing initial snapshot")?;
    let mut v2 = f.base.clone();
    v2.refs.insert(
        "audit".to_string(),
        SnapshotReference {
            snapshot_id: snap_1,
            retention: SnapshotRetention::Branch {
                min_snapshots_to_keep: Some(4),
                max_snapshot_age_ms: None,
                max_ref_age_ms: None,
            },
        },
    );
    let v2_bytes = encode_metadata_file(&f.base_file, &v2.to_json()?)?;
    f.context
        .base
        .put(
            &Path::from(f.base_file.clone()),
            Bytes::from(v2_bytes).into(),
        )
        .await?;
    let planned_location = table_metadata_location(&f.url, "metadata/v2.metadata.json")?;

    // Concurrently advance `main` to v3 (last_sequence_number = 2) while `audit` stays at snap_1.
    append(&f, 1).await?.await?;
    let v3_file = find_latest_metadata_file(&f.context.base, &f.url).await?;
    let v3 = TableMetadata::from_json(&load_metadata_file_bytes(&f.context.base, &v3_file).await?)?;
    assert_eq!(v3.last_sequence_number, 2);
    let snap_2 = v3.current_snapshot_id.ok_or("missing main snapshot")?;
    assert_ne!(snap_2, snap_1);
    assert_eq!(v3.refs.get("audit").map(|r| r.snapshot_id), Some(snap_1));
    let live_v3_location = table_metadata_location(&f.url, "metadata/v3.metadata.json")?;

    let provider = Arc::new(RestBranchCatalog {
        pointer: Mutex::new(live_v3_location),
        last_sequence_number: Mutex::new(v3.last_sequence_number),
        commits: Mutex::new(Vec::new()),
    });
    let manager = Arc::new(CatalogManager::try_new(CatalogManagerOptions {
        catalogs: HashMap::from([("rest".into(), provider.clone() as Arc<dyn CatalogProvider>)]),
        default_catalog: "rest".into(),
        default_database: vec!["db".into()],
        global_temporary_database: vec!["global_temp".into()],
    })?);
    let session = SessionContext::new_with_config(SessionConfig::new().with_extension(manager));
    session
        .runtime_env()
        .register_object_store(&f.url, f.store.clone());
    let lakehouse_table = LakehouseExecutionContext::catalog_table_context(
        CatalogProviderId("rest".into()),
        vec!["rest".into(), "db".into(), "t".into()],
        CatalogTableIdentity {
            table_id: v2.table_uuid.map(|id| id.to_string()),
            table_uri: Some(f.url.to_string()),
        },
        LakehouseOperation::Maintenance,
        LakehouseFormat::Iceberg,
        LakehouseAuthority::CatalogAuthoritative {
            lifecycle: TableLifecycle::Managed,
            pointer: MetadataPointerAuthority::IcebergRest,
            commit: CommitAuthority::IcebergRestCommit,
        },
        ScanAuthority::ClientLakeSource,
    );

    let run_branch_rewrite = |value: i64| {
        let session = &session;
        let lakehouse_table = &lakehouse_table;
        let planned_location = &planned_location;
        let f = &f;
        async move {
            let file = data_file(&f.context, "old", 1, value).await?;
            let schema = iceberg_action_schema()?;
            let actions = datafusion::arrow::compute::concat_batches(
                &schema,
                &[
                    encode_add_data_files(vec![file])?,
                    encode_commit_meta(CommitMeta {
                        table_uri: f.url.to_string(),
                        row_count: 1,
                        // Plan-time metadata-location points to v2 before `main` advanced to v3.
                        table_properties: vec![(
                            "metadata-location".into(),
                            planned_location.clone(),
                        )],
                        lakehouse_table: Some(lakehouse_table.clone()),
                        ..Default::default()
                    })?,
                ],
            )?;
            let input = MemorySourceConfig::try_new_exec(&[vec![actions]], schema, None)?;
            IcebergCommitExec::new(
                input,
                f.url.clone(),
                Some(lakehouse_table.clone()),
                SnapshotUpdateKind::RewriteDataFiles,
            )
            .with_commit_target(SnapshotCommitTarget::branch("audit", false))
            .with_expected_snapshot_id(Some(Some(snap_1)))
            .with_removed_data_file_paths(vec!["memory:///table/data/old-0.parquet".into()])
            .execute(0, session.task_ctx())?
            .try_collect::<Vec<_>>()
            .await?;
            TestResult::Ok(())
        }
    };

    // Concurrent `main` advance must NOT fail or send a stale sequence number for branch `audit`.
    run_branch_rewrite(10).await?;
    {
        let commits = provider
            .commits
            .lock()
            .map_err(|_| "commits lock poisoned")?;
        assert_eq!(commits.len(), 1);
        let (requirements, updates) = &commits[0];
        assert!(requirements.iter().any(|r| matches!(
            r,
            TableRequirement::RefSnapshotIdMatch { r#ref, snapshot_id }
                if r#ref == "audit" && *snapshot_id == Some(snap_1)
        )));
        assert!(!requirements.iter().any(|r| matches!(
            r,
            TableRequirement::RefSnapshotIdMatch { r#ref, .. } if r#ref == "main"
        )));
        let added = updates.iter().find_map(|u| match u {
            TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
            _ => None,
        });
        let added = added.ok_or("missing AddSnapshot update")?;
        assert_eq!(added.sequence_number(), 3);
        assert_eq!(added.parent_snapshot_id(), Some(snap_1));
        assert!(updates.iter().any(|u| matches!(
            u,
            TableUpdate::SetSnapshotRef { ref_name, reference }
                if ref_name == "audit"
                    && matches!(
                        reference.retention,
                        SnapshotRetention::Branch { min_snapshots_to_keep: Some(4), .. }
                    )
        )));
    }

    // If `audit` itself advanced concurrently in the live catalog metadata, commit must fail
    // before calling commit_lakehouse_table.
    let mut v4 = v3.clone();
    v4.refs.insert(
        "audit".to_string(),
        SnapshotReference {
            snapshot_id: snap_2,
            retention: SnapshotRetention::Branch {
                min_snapshots_to_keep: Some(4),
                max_snapshot_age_ms: None,
                max_ref_age_ms: None,
            },
        },
    );
    let v4_file = "table/metadata/v4.metadata.json";
    let v4_bytes = encode_metadata_file(v4_file, &v4.to_json()?)?;
    f.context
        .base
        .put(&Path::from(v4_file), Bytes::from(v4_bytes).into())
        .await?;
    *provider
        .pointer
        .lock()
        .map_err(|_| "pointer lock poisoned")? =
        table_metadata_location(&f.url, "metadata/v4.metadata.json")?;
    let err = run_branch_rewrite(11)
        .await
        .err()
        .ok_or("expected conflict when branch audit moved")?;
    assert!(
        err.to_string().contains("audit") && err.to_string().contains("expected snapshot"),
        "{err}"
    );
    assert_eq!(
        provider
            .commits
            .lock()
            .map_err(|_| "commits lock poisoned")?
            .len(),
        1
    );
    Ok(())
}
