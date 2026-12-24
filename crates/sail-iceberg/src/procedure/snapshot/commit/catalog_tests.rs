// SPDX-License-Identifier: Apache-2.0

//! Exercise the procedure's pointer-publication boundary through CatalogManager.
#![expect(clippy::expect_used)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use datafusion::prelude::{SessionConfig, SessionContext};
use futures::TryStreamExt;
use object_store::ObjectStoreExt;
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::manager::{CatalogManager, CatalogManagerOptions};
use sail_catalog::provider::*;
use sail_common_datafusion::catalog::managed::{
    METADATA_LOCATION_UNDERSCORE_KEY, PREVIOUS_METADATA_LOCATION_KEY,
};
use sail_common_datafusion::catalog::*;

use super::*;
use crate::io::test_store::{PutFault, TestStore};
use crate::procedure::rewrite_manifests::tests::{operation, output_schema};

#[derive(Clone, Copy)]
enum CasFault {
    None,
    Conflicts(usize),
    Move(&'static str),
    Reject,
    LostAck,
    Pause,
}

struct PointerCatalog {
    pointer: Mutex<String>,
    attempts: AtomicUsize,
    fault: CasFault,
    paused: tokio::sync::Notify,
    marker: Mutex<Option<&'static str>>,
}

fn unsupported<T>() -> CatalogResult<T> {
    Err(CatalogError::NotSupported(
        "unused test catalog operation".into(),
    ))
}

#[async_trait::async_trait]
impl sail_catalog::mirror::MetadataMirrorPort for PointerCatalog {
    fn mirror_capabilities(&self) -> sail_catalog::mirror::MetadataMirrorCapabilities {
        sail_catalog::mirror::MetadataMirrorCapabilities {
            iceberg_pointer_gc: true,
            ..Default::default()
        }
    }

    async fn load_mirror_entry(
        &self,
        _: &Namespace,
        _: &str,
    ) -> CatalogResult<Option<sail_catalog::mirror::MirrorTableEntry>> {
        unsupported()
    }

    async fn cas_update_mirror_entry(
        &self,
        _: &Namespace,
        _: &str,
        _: &sail_catalog::mirror::MirrorRevision,
        _: sail_catalog::mirror::MirrorTableUpdate,
    ) -> CatalogResult<sail_catalog::mirror::MirrorWriteResult> {
        unsupported()
    }

    async fn create_mirror_entry(
        &self,
        _: &Namespace,
        _: &str,
        _: sail_catalog::mirror::MirrorTableCreate,
    ) -> CatalogResult<sail_catalog::mirror::MirrorWriteResult> {
        unsupported()
    }

    async fn delete_mirror_entry_if_revision(
        &self,
        _: &Namespace,
        _: &str,
        _: &sail_catalog::mirror::MirrorRevision,
    ) -> CatalogResult<bool> {
        unsupported()
    }

    async fn alter_table_with_schema(
        &self,
        _: &Namespace,
        _: &str,
        _: AlterTableOptions,
        _: datafusion::arrow::datatypes::SchemaRef,
    ) -> CatalogResult<()> {
        unsupported()
    }
}

#[async_trait::async_trait]
impl CatalogProvider for PointerCatalog {
    fn ports(&self) -> sail_catalog::provider::CatalogPorts<'_> {
        sail_catalog::provider::CatalogPorts {
            metadata_mirror: Some(self),
            ..Default::default()
        }
    }

    fn get_name(&self) -> &str {
        "test"
    }
    async fn get_table(&self, _: &Namespace, _: &str) -> CatalogResult<TableStatus> {
        Ok(TableStatus {
            catalog: Some("test".into()),
            database: vec!["default".into()],
            name: "items".into(),
            kind: TableKind::Table {
                columns: vec![],
                comment: None,
                constraints: vec![],
                location: None,
                format: "iceberg".into(),
                partition_by: vec![],
                sort_by: vec![],
                bucket_by: None,
                properties: {
                    let pointer = self.pointer.lock().expect("pointer").clone();
                    if pointer.is_empty() {
                        vec![]
                    } else {
                        let mut properties =
                            vec![(METADATA_LOCATION_UNDERSCORE_KEY.into(), pointer)];
                        if let Some(marker) = *self.marker.lock().expect("marker") {
                            properties.push((marker.into(), "ICEBERG".into()));
                        }
                        properties
                    }
                },
                is_external: true,
            },
            catalog_metadata: vec![],
        })
    }
    async fn alter_table(
        &self,
        _: &Namespace,
        _: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
        let AlterTableOptions::SetTableProperties { properties } = options else {
            return unsupported();
        };
        let properties = properties.into_iter().collect::<HashMap<_, _>>();
        if let CasFault::Move(location) = self.fault
            && attempt == 1
        {
            *self.pointer.lock().expect("pointer") = location.into();
            return Err(CatalogError::Conflict("concurrent table move".into()));
        }
        if matches!(self.fault, CasFault::Conflicts(count) if attempt <= count) {
            return Err(CatalogError::Conflict("injected pointer conflict".into()));
        }
        if matches!(self.fault, CasFault::Reject) {
            return Err(CatalogError::NotSupported(
                "injected pointer rejection".into(),
            ));
        }
        if matches!(self.fault, CasFault::Pause) {
            self.paused.notify_one();
            std::future::pending::<()>().await;
        }
        let mut pointer = self.pointer.lock().expect("pointer");
        assert_eq!(
            properties
                .get(PREVIOUS_METADATA_LOCATION_KEY)
                .map(String::as_str)
                .unwrap_or(""),
            pointer.as_str(),
        );
        *pointer = properties[METADATA_LOCATION_UNDERSCORE_KEY].clone();
        if matches!(self.fault, CasFault::LostAck) {
            Err(CatalogError::CommitStateUnknown(
                "injected lost pointer acknowledgement".to_string().into(),
            ))
        } else {
            Ok(())
        }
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
    async fn list_databases(&self, _: Option<&Namespace>) -> CatalogResult<Vec<DatabaseStatus>> {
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
    async fn drop_table(&self, _: &Namespace, _: &str, _: DropTableOptions) -> CatalogResult<()> {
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

async fn fixture(
    cas_fault: CasFault,
    put_fault: Option<PutFault>,
) -> (
    Arc<TestStore>,
    Arc<PointerCatalog>,
    Arc<TaskContext>,
    url::Url,
    LakehouseExecutionContext,
) {
    let (store, _, url, _) = super::tests::commit_fixture(None, false, false).await;
    let mut store = TestStore::new(store.inner.clone());
    store.fault = put_fault.map(|fault| ("00002-".into(), fault));
    let pointer = url
        .join("metadata/v1.metadata.json")
        .expect("metadata URL")
        .to_string();
    pointer_fixture(cas_fault, Arc::new(store), url, pointer)
}

fn pointer_fixture(
    cas_fault: CasFault,
    store: Arc<TestStore>,
    url: url::Url,
    pointer: String,
) -> (
    Arc<TestStore>,
    Arc<PointerCatalog>,
    Arc<TaskContext>,
    url::Url,
    LakehouseExecutionContext,
) {
    let catalog = Arc::new(PointerCatalog {
        pointer: Mutex::new(pointer),
        attempts: AtomicUsize::new(0),
        fault: cas_fault,
        paused: tokio::sync::Notify::new(),
        marker: Mutex::new(None),
    });
    let manager = CatalogManager::try_new(CatalogManagerOptions {
        catalogs: HashMap::from([("test".into(), catalog.clone() as Arc<dyn CatalogProvider>)]),
        default_catalog: "test".into(),
        default_database: vec!["default".into()],
        global_temporary_database: vec!["global_temp".into()],
    })
    .expect("manager");
    let session =
        SessionContext::new_with_config(SessionConfig::new().with_extension(Arc::new(manager)));
    session
        .runtime_env()
        .register_object_store(&url, store.clone());
    let mut context = LakehouseExecutionContext::catalog_table_context(
        CatalogProviderId("test".into()),
        vec!["test".into(), "default".into(), "items".into()],
        CatalogTableIdentity {
            table_id: None,
            table_uri: Some(url.to_string()),
        },
        LakehouseOperation::Maintenance,
        LakehouseFormat::Iceberg,
        LakehouseAuthority::PathManaged,
        ScanAuthority::ClientLakeSource,
    );
    context.commit = CommitAuthority::IcebergMetadataLocationCas;
    (store, catalog, session.task_ctx(), url, context)
}

#[tokio::test]
async fn procedure_refresh_tolerates_only_trailing_slashes_in_table_identity() {
    let (_, _, _, _, context) = fixture(CasFault::None, None).await;
    let binding = LakehouseTableBinding::from_execution(&context);
    let mut refreshed = context.clone();
    refreshed.table_identity.table_uri = context
        .table_identity
        .table_uri
        .as_deref()
        .map(|uri| format!("{uri}/"));
    assert_ne!(refreshed.table_identity, context.table_identity);
    assert!(validate_expiration_context(&context, &refreshed).is_ok());
    assert!(binding.matches_execution(&refreshed));
    assert!(binding.matches_access_context(&refreshed));

    refreshed.table_identity.table_id = Some("other".into());
    assert!(validate_expiration_context(&context, &refreshed).is_err());
    assert!(!binding.matches_access_context(&refreshed));

    refreshed.table_identity.table_id = context.table_identity.table_id.clone();
    refreshed.table_identity.table_uri = Some("memory://bucket/other".into());
    assert!(validate_expiration_context(&context, &refreshed).is_err());
    assert!(!binding.matches_access_context(&refreshed));
}

#[tokio::test]
async fn expiration_rejects_classification_only_without_mutating_catalog_or_files() {
    use sail_common_datafusion::lakeprocedure::{LakeProcedureInvocation, LakeProcedureValue};

    use crate::procedure::descriptor::IcebergProcedureType;

    // Classification-only providers without table_type=ICEBERG must not silently fall back
    // to filesystem publication.
    let (store, catalog, ctx, url, context) = fixture(CasFault::None, None).await;
    *catalog.marker.lock().expect("marker") = Some("classification");
    let before = store
        .inner
        .list(None)
        .try_collect::<Vec<_>>()
        .await
        .expect("inventory");
    let pointer = catalog.pointer.lock().expect("pointer").clone();
    let procedure = IcebergProcedureType::ExpireSnapshots
        .descriptor()
        .expect("descriptor");
    let schema = procedure.schema();
    let mut arguments = vec![LakeProcedureValue::Null; procedure.parameters.len()];
    arguments[0] = LakeProcedureValue::Utf8("items".into());
    let operation = ExpireSnapshots::from_invocation(&LakeProcedureInvocation {
        procedure,
        arguments,
    })
    .expect("operation");
    let error = commit_snapshot_operation(&ctx, &url, &[], Some(&context), operation, schema)
        .await
        .expect_err("classification-only registration must be rejected");
    assert!(
        error
            .to_string()
            .contains("Iceberg garbage collection supports only"),
        "{error}"
    );
    assert_eq!(catalog.attempts.load(Ordering::SeqCst), 0);
    assert_eq!(store.puts.load(Ordering::SeqCst), 0);
    assert!(store.deletes.lock().expect("deletes").is_empty());
    assert_eq!(*catalog.pointer.lock().expect("pointer"), pointer);
    assert_eq!(
        store
            .inner
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .expect("inventory"),
        before
    );
}

async fn two_snapshot_pointer_fixture(
    cas_fault: CasFault,
) -> (
    Arc<TestStore>,
    Arc<PointerCatalog>,
    Arc<TaskContext>,
    url::Url,
    LakehouseExecutionContext,
    String,
) {
    use crate::procedure::rewrite_manifests::tests::entry;
    use crate::spec::{
        FormatVersion, ManifestContentType, ManifestListWriteContext, ManifestListWriter,
        ManifestMetadata, ManifestWriter, PartitionSpec, Schema as IcebergSchema,
    };

    let url = url::Url::parse("memory://bucket/table/").expect("url");
    let memory = Arc::new(object_store::memory::InMemory::new());
    let store_ctx = StoreContext::new(memory.clone(), &url).expect("store");
    let schema = IcebergSchema::builder().build().expect("schema");
    let spec = PartitionSpec::unpartitioned_spec();

    // Write two snapshots: snapshot 10 (old.parquet) and snapshot 20 (live.parquet).
    let write_snapshot =
        |snap_id: i64, seq: i64, data_name: &str, manifest_name: &str, list_name: &str| {
            let store_ctx = StoreContext::new(memory.clone(), &url).expect("store");
            let schema = schema.clone();
            let spec = spec.clone();
            let data_name = data_name.to_string();
            let manifest_name = manifest_name.to_string();
            let list_name = list_name.to_string();
            async move {
                let data_rel = format!("data/{data_name}");
                store_ctx
                    .prefixed
                    .put(
                        &Path::from(data_rel.as_str()),
                        b"parquet-bytes".to_vec().into(),
                    )
                    .await
                    .expect("put data");
                let mut writer = ManifestWriter::new(
                    Some(snap_id),
                    None,
                    ManifestMetadata::new(
                        Arc::new(schema),
                        0,
                        spec,
                        FormatVersion::V2,
                        ManifestContentType::Data,
                    ),
                );
                let mut manifest_entry = entry(1, FormatVersion::V2);
                manifest_entry.data_file.file_path = format!("memory://bucket/table/{data_rel}");
                writer.add_entry(manifest_entry);
                let manifest_bytes = writer.to_avro_bytes_v2().expect("manifest");
                let manifest_rel = format!("metadata/{manifest_name}");
                let manifest_uri = format!("memory://bucket/table/{manifest_rel}");
                let mut descriptor = writer
                    .into_manifest_file(manifest_uri, 0, snap_id)
                    .expect("descriptor");
                descriptor.manifest_length = manifest_bytes.len() as i64;
                store_ctx
                    .prefixed
                    .put(&Path::from(manifest_rel.as_str()), manifest_bytes.into())
                    .await
                    .expect("put manifest");
                let mut list = ManifestListWriter::new();
                list.append(descriptor);
                let list_bytes = list
                    .to_bytes_with_context(ManifestListWriteContext {
                        version: FormatVersion::V2,
                        snapshot_id: snap_id,
                        parent_snapshot_id: (snap_id == 20).then_some(10),
                        sequence_number: seq,
                        first_row_id: None,
                    })
                    .expect("list");
                let list_rel = format!("metadata/{list_name}");
                store_ctx
                    .prefixed
                    .put(&Path::from(list_rel.as_str()), list_bytes.into())
                    .await
                    .expect("put list");
            }
        };

    write_snapshot(10, 1, "old.parquet", "m10.avro", "snap-10.avro").await;
    write_snapshot(20, 2, "live.parquet", "m20.avro", "snap-20.avro").await;

    let metadata: TableMetadata = serde_json::from_value(serde_json::json!({
        "format-version": 2,
        "table-uuid": "00000000-0000-0000-0000-000000000042",
        "location": "memory://bucket/table",
        "last-sequence-number": 2,
        "last-updated-ms": 2000,
        "last-column-id": 0,
        "current-schema-id": 0,
        "schemas": [schema],
        "default-spec-id": 0,
        "partition-specs": [spec],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "current-snapshot-id": 20,
        "refs": {
            "main": { "snapshot-id": 20, "type": "branch" }
        },
        "snapshots": [
            {
                "snapshot-id": 10,
                "sequence-number": 1,
                "timestamp-ms": 1000,
                "manifest-list": "memory://bucket/table/metadata/snap-10.avro",
                "summary": {"operation": "append"}
            },
            {
                "snapshot-id": 20,
                "parent-snapshot-id": 10,
                "sequence-number": 2,
                "timestamp-ms": 2000,
                "manifest-list": "memory://bucket/table/metadata/snap-20.avro",
                "summary": {"operation": "overwrite"}
            }
        ]
    }))
    .expect("metadata");

    let initial_pointer = "memory://bucket/table/metadata/00001-base.metadata.json".to_string();
    store_ctx
        .prefixed
        .put(
            &Path::from("metadata/00001-base.metadata.json"),
            metadata.to_json().expect("json").into(),
        )
        .await
        .expect("put metadata");

    let store = Arc::new(TestStore::new(memory));
    let (store, catalog, ctx, url, _) =
        pointer_fixture(cas_fault, store, url, initial_pointer.clone());
    *catalog.marker.lock().expect("marker") = Some("table_type");

    let resolved = IcebergCatalogCommitCoordinator::load_gc_table(
        ctx.as_ref(),
        &["test".into(), "default".into(), "items".into()],
    )
    .await
    .expect("resolve pointer-authoritative table");
    assert_eq!(
        resolved.execution.commit,
        CommitAuthority::IcebergMetadataLocationCas
    );
    (
        store,
        catalog,
        ctx,
        url,
        resolved.execution,
        initial_pointer,
    )
}

fn expire_operation(
    older_than_us: Option<i64>,
    retain_last: Option<i32>,
) -> (ExpireSnapshots, datafusion::arrow::datatypes::SchemaRef) {
    use sail_common_datafusion::lakeprocedure::{LakeProcedureInvocation, LakeProcedureValue};

    use crate::procedure::descriptor::IcebergProcedureType;

    let procedure = IcebergProcedureType::ExpireSnapshots
        .descriptor()
        .expect("descriptor");
    let schema = procedure.schema();
    let mut arguments = vec![LakeProcedureValue::Null; procedure.parameters.len()];
    arguments[0] = LakeProcedureValue::Utf8("items".into());
    if let Some(ts) = older_than_us {
        arguments[1] = LakeProcedureValue::TimestampMicros(ts);
    }
    if let Some(retain) = retain_last {
        arguments[2] = LakeProcedureValue::Int32(retain);
    }
    let operation = ExpireSnapshots::from_invocation(&LakeProcedureInvocation {
        procedure,
        arguments,
    })
    .expect("operation");
    (operation, schema)
}

fn expiration_counts(batch: &RecordBatch) -> [i64; 6] {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::Int64Type;

    std::array::from_fn(|i| batch.column(i).as_primitive::<Int64Type>().value(0))
}

#[tokio::test]
async fn expiration_succeeds_on_pointer_authoritative_catalog() {
    let (store, catalog, ctx, url, context, initial_pointer) =
        two_snapshot_pointer_fixture(CasFault::None).await;
    let (operation, schema) = expire_operation(Some(5_000_000), Some(1));
    let output = commit_snapshot_operation(&ctx, &url, &[], Some(&context), operation, schema)
        .await
        .expect("expire_snapshots on pointer-authoritative catalog");

    // 1 data file, 0 pos deletes, 0 eq deletes, 1 manifest, 1 manifest list, 0 stats
    assert_eq!(expiration_counts(&output), [1, 0, 0, 1, 1, 0]);
    assert_eq!(catalog.attempts.load(Ordering::SeqCst), 1);

    let new_pointer = catalog.pointer.lock().expect("pointer").clone();
    assert_ne!(new_pointer, initial_pointer);
    assert!(new_pointer.contains("/metadata/00002-"), "{new_pointer}");

    // Verify new metadata has only snapshot 20 and records the old metadata in metadata-log.
    let store_ctx = StoreContext::new(store.inner.clone(), &url).expect("store");
    let (_, new_path) = store_ctx.resolve(&new_pointer).expect("resolve");
    let bytes = store
        .inner
        .get(&new_path)
        .await
        .expect("get new metadata")
        .bytes()
        .await
        .expect("bytes");
    let committed = TableMetadata::from_json(&bytes).expect("parse metadata");
    assert_eq!(committed.snapshots.len(), 1);
    assert_eq!(committed.snapshots[0].snapshot_id, 20);
    assert!(
        committed
            .metadata_log
            .iter()
            .any(|entry| entry.metadata_file == initial_pointer)
    );

    // Expired files are deleted; live files and metadata files remain.
    assert!(
        store
            .inner
            .head(&Path::from("table/data/old.parquet"))
            .await
            .is_err()
    );
    assert!(
        store
            .inner
            .head(&Path::from("table/metadata/m10.avro"))
            .await
            .is_err()
    );
    assert!(
        store
            .inner
            .head(&Path::from("table/metadata/snap-10.avro"))
            .await
            .is_err()
    );
    assert!(
        store
            .inner
            .head(&Path::from("table/data/live.parquet"))
            .await
            .is_ok()
    );
    assert!(
        store
            .inner
            .head(&Path::from("table/metadata/m20.avro"))
            .await
            .is_ok()
    );
    assert!(
        store
            .inner
            .head(&Path::from("table/metadata/snap-20.avro"))
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn expiration_respects_retain_last_and_older_than_on_pointer_authoritative_catalog() {
    // retain_last = 2 retains both snapshots -> no catalog mutation, no deletions.
    let (store, catalog, ctx, url, context, initial_pointer) =
        two_snapshot_pointer_fixture(CasFault::None).await;
    let (operation, schema) = expire_operation(Some(5_000_000), Some(2));
    let output = commit_snapshot_operation(&ctx, &url, &[], Some(&context), operation, schema)
        .await
        .expect("retain_last=2");
    assert_eq!(expiration_counts(&output), [0, 0, 0, 0, 0, 0]);
    assert_eq!(catalog.attempts.load(Ordering::SeqCst), 0);
    assert_eq!(*catalog.pointer.lock().expect("pointer"), initial_pointer);
    assert!(
        store
            .inner
            .head(&Path::from("table/data/old.parquet"))
            .await
            .is_ok()
    );

    // older_than before snapshot 10 timestamp (1000ms = 1_000_000us) -> nothing expires.
    let (operation, schema) = expire_operation(Some(500_000), Some(1));
    let output = commit_snapshot_operation(&ctx, &url, &[], Some(&context), operation, schema)
        .await
        .expect("older_than before all snapshots");
    assert_eq!(expiration_counts(&output), [0, 0, 0, 0, 0, 0]);
    assert_eq!(catalog.attempts.load(Ordering::SeqCst), 0);
    assert_eq!(*catalog.pointer.lock().expect("pointer"), initial_pointer);
    assert!(
        store
            .inner
            .head(&Path::from("table/data/old.parquet"))
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn expiration_retries_cas_conflict_and_handles_exhausted_conflict_on_pointer_authoritative_catalog()
 {
    // 1 conflict -> cleans up unpublished metadata and succeeds on retry.
    let (store, catalog, ctx, url, context, initial_pointer) =
        two_snapshot_pointer_fixture(CasFault::Conflicts(1)).await;
    let (operation, schema) = expire_operation(Some(5_000_000), Some(1));
    let output = commit_snapshot_operation(&ctx, &url, &[], Some(&context), operation, schema)
        .await
        .expect("succeeds after 1 CAS conflict");
    assert_eq!(expiration_counts(&output), [1, 0, 0, 1, 1, 0]);
    assert_eq!(catalog.attempts.load(Ordering::SeqCst), 2);
    assert_ne!(*catalog.pointer.lock().expect("pointer"), initial_pointer);
    assert!(
        store
            .inner
            .head(&Path::from("table/data/old.parquet"))
            .await
            .is_err()
    );
    assert!(
        store
            .inner
            .head(&Path::from("table/data/live.parquet"))
            .await
            .is_ok()
    );

    // Exhausted conflicts -> fails cleanly, preserves pointer and all files.
    let (store, catalog, ctx, url, context, initial_pointer) =
        two_snapshot_pointer_fixture(CasFault::Conflicts(MAX_PROCEDURE_COMMIT_RETRIES)).await;
    let (operation, schema) = expire_operation(Some(5_000_000), Some(1));
    let error = commit_snapshot_operation(&ctx, &url, &[], Some(&context), operation, schema)
        .await
        .expect_err("exhausted CAS conflicts");
    assert!(
        error.to_string().contains("concurrent metadata updates"),
        "{error}"
    );
    assert_eq!(
        catalog.attempts.load(Ordering::SeqCst),
        MAX_PROCEDURE_COMMIT_RETRIES
    );
    assert_eq!(*catalog.pointer.lock().expect("pointer"), initial_pointer);
    assert!(
        store
            .inner
            .head(&Path::from("table/data/old.parquet"))
            .await
            .is_ok()
    );
    assert!(
        store
            .inner
            .head(&Path::from("table/data/live.parquet"))
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn expiration_unknown_cas_outcome_preserves_files_on_pointer_authoritative_catalog() {
    let (store, catalog, ctx, url, context, _) =
        two_snapshot_pointer_fixture(CasFault::LostAck).await;
    let (operation, schema) = expire_operation(Some(5_000_000), Some(1));
    let error = commit_snapshot_operation(&ctx, &url, &[], Some(&context), operation, schema)
        .await
        .expect_err("lost ack");
    assert!(
        error
            .to_string()
            .contains("injected lost pointer acknowledgement"),
        "{error}"
    );
    assert_eq!(catalog.attempts.load(Ordering::SeqCst), 1);
    // Unknown commit state must NOT delete any data, manifest, or newly written metadata files.
    assert!(store.deletes.lock().expect("deletes").is_empty());
    assert!(
        store
            .inner
            .head(&Path::from("table/data/old.parquet"))
            .await
            .is_ok()
    );
    assert!(
        store
            .inner
            .head(&Path::from("table/data/live.parquet"))
            .await
            .is_ok()
    );
}

async fn assert_pointer_is_readable(store: &TestStore, catalog: &PointerCatalog, url: &url::Url) {
    let pointer = catalog.pointer.lock().expect("pointer").clone();
    let store = StoreContext::new(store.inner.clone(), url).expect("store");
    let (base, path) = store.resolve(&pointer).expect("path");
    let metadata = TableMetadata::from_json(
        &base
            .get(&path)
            .await
            .expect("metadata")
            .bytes()
            .await
            .expect("bytes"),
    )
    .expect("metadata");
    let files = crate::table::files::collect_live_files(&store, &metadata, 1, |file| {
        Ok(Some(file.file_path))
    })
    .await
    .expect("read files");
    assert_eq!(files.len(), 2);
}

#[tokio::test]
async fn partial_progress_planning_reads_manifests_from_the_metadata_store() -> Result<()> {
    let (store, _, ctx, url, mut context) = fixture(CasFault::None, None).await;
    let friendly = url::Url::parse("memory://friendly/table/").expect("friendly URL");
    ctx.runtime_env()
        .register_object_store(&friendly, Arc::new(object_store::memory::InMemory::new()));
    context.pointer = MetadataPointerAuthority::IcebergRest;
    context.commit = CommitAuthority::IcebergRestCommit;
    context.table_identity.table_uri = Some(friendly.to_string());
    let (resolved, metadata) = load_commit_metadata(&ctx, &friendly, &[], Some(&context)).await?;
    let expected: Arc<dyn object_store::ObjectStore> = store;
    assert!(Arc::ptr_eq(&resolved.base, &expected));
    assert_eq!(
        resolved.prefix_path,
        crate::utils::url_to_object_path(&url)?
    );
    let files = crate::table::files::collect_live_files(&resolved, &metadata, 1, |file| {
        Ok(Some(file.file_path))
    })
    .await?;
    assert_eq!(files.len(), 2);
    Ok(())
}

#[tokio::test]
async fn rest_procedure_rejects_replaced_table_before_rebinding() {
    let (_, catalog, ctx, _, mut context) = fixture(CasFault::None, None).await;
    let original = url::Url::parse("memory://original/table/").expect("original URL");
    ctx.runtime_env()
        .register_object_store(&original, Arc::new(object_store::memory::InMemory::new()));
    context.pointer = MetadataPointerAuthority::IcebergRest;
    context.commit = CommitAuthority::IcebergRestCommit;
    context.table_identity.table_uri = Some(original.to_string());
    context.table_identity.table_id = Some(uuid::Uuid::new_v4().to_string());

    let planning = load_commit_metadata(&ctx, &original, &[], Some(&context)).await;
    let commit = commit_snapshot_operation(
        &ctx,
        &original,
        &[],
        Some(&context),
        operation(),
        output_schema(),
    )
    .await;
    for error in [planning.err(), commit.err()] {
        let error = error.expect("replacement must be rejected");
        assert!(error.to_string().contains("Catalog UUID"), "{error}");
    }
    assert_eq!(catalog.attempts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn procedure_retry_rejects_a_moved_metadata_root() {
    const MOVED: &str = "memory://bucket/moved/custom/v2.metadata.json";
    let (store, _, url, mut metadata) = super::tests::commit_fixture(None, false, false).await;
    metadata.ensure_required_format_fields();
    metadata
        .properties
        .insert("write.metadata.path".into(), "custom".into());
    let original = url.join("metadata/v1.metadata.json").expect("original URL");
    for pointer in [original.as_str(), MOVED] {
        if pointer == MOVED {
            metadata.location = "memory://bucket/moved".into();
        }
        let path =
            crate::table::metadata_loader::metadata_location_to_object_path(pointer).expect("path");
        store
            .inner
            .put(&path, metadata.to_json().expect("json").into())
            .await
            .expect("metadata");
    }
    let (store, catalog, ctx, url, mut context) =
        pointer_fixture(CasFault::Move(MOVED), store, url, original.to_string());
    context.pointer = MetadataPointerAuthority::CatalogPropertyCas;
    let before = store
        .inner
        .list(None)
        .try_collect::<Vec<_>>()
        .await
        .expect("inventory");
    let error = commit_snapshot_operation(
        &ctx,
        &url,
        &[],
        Some(&context),
        operation(),
        output_schema(),
    )
    .await
    .expect_err("stale root");
    assert!(
        error.to_string().contains("table location changed"),
        "{error}"
    );
    assert_eq!(catalog.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(*catalog.pointer.lock().expect("pointer"), MOVED);
    assert_eq!(
        store
            .inner
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .expect("inventory"),
        before
    );
}

#[tokio::test]
async fn unique_metadata_and_manifests_follow_definite_cas_outcomes() {
    for conflicts in [0, 1, MAX_PROCEDURE_COMMIT_RETRIES] {
        let (store, catalog, ctx, url, mut context) =
            fixture(CasFault::Conflicts(conflicts), None).await;
        // Property-based catalogs do not guarantee an Iceberg UUID here.
        context.table_identity.table_id = Some("legacy-id".into());
        let before = store
            .inner
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .expect("list");
        let result = commit_snapshot_operation(
            &ctx,
            &url,
            &[],
            Some(&context),
            operation(),
            output_schema(),
        )
        .await;
        assert_eq!(result.is_err(), conflicts == MAX_PROCEDURE_COMMIT_RETRIES);
        assert_eq!(
            catalog.attempts.load(Ordering::SeqCst),
            (conflicts + 1).min(MAX_PROCEDURE_COMMIT_RETRIES)
        );
        assert_eq!(store.deletes.lock().expect("deletes").len(), conflicts * 3);
        if conflicts == MAX_PROCEDURE_COMMIT_RETRIES {
            crate::io::test_store::assert_commit_retryability(
                &result.expect_err("conflict"),
                false,
            );
            assert_eq!(
                store
                    .inner
                    .list(None)
                    .try_collect::<Vec<_>>()
                    .await
                    .expect("list"),
                before
            );
        } else {
            assert_pointer_is_readable(&store, &catalog, &url).await;
        }
    }
}

#[tokio::test]
async fn metadata_retention_requires_acknowledged_pointer_publication() -> Result<()> {
    for (fault, fail_delete) in [
        (CasFault::None, false),
        (CasFault::None, true),
        (CasFault::Conflicts(MAX_PROCEDURE_COMMIT_RETRIES), false),
        (CasFault::LostAck, false),
    ] {
        let (store, catalog, ctx, url, context) = fixture(fault, None).await;
        let base = Path::from("table/metadata/v1.metadata.json");
        let previous = Path::from("table/archive/00000-old.metadata.json");
        if fail_delete {
            store
                .delete_failures
                .lock()
                .expect("failures")
                .insert(previous.clone(), 1);
        }
        let bytes = store.inner.get(&base).await?.bytes().await?;
        store.inner.put(&previous, bytes.clone().into()).await?;
        let mut metadata = TableMetadata::from_json(&bytes).expect("metadata");
        metadata.metadata_log.push(crate::spec::MetadataLog {
            metadata_file: url
                .join("archive/00000-old.metadata.json")
                .expect("URL")
                .into(),
            timestamp_ms: metadata.last_updated_ms,
        });
        metadata.last_updated_ms += 1;
        metadata.properties.extend([
            ("write.metadata.previous-versions-max".into(), "1".into()),
            (
                "write.metadata.delete-after-commit.enabled".into(),
                "true".into(),
            ),
        ]);
        let base_bytes = metadata.to_json().expect("metadata");
        store.inner.put(&base, base_bytes.clone().into()).await?;
        let result = commit_snapshot_operation(
            &ctx,
            &url,
            &[],
            Some(&context),
            operation(),
            output_schema(),
        )
        .await;

        let confirmed = matches!(fault, CasFault::None);
        assert_eq!(result.is_ok(), confirmed);
        let pointer = catalog.pointer.lock().expect("pointer").clone();
        let published = !matches!(fault, CasFault::Conflicts(_));
        assert_eq!(pointer.contains("00002-"), published);
        assert_eq!(store.inner.get(&base).await?.bytes().await?, base_bytes);
        assert_eq!(
            store.deletes.lock().expect("deletes").contains(&previous),
            confirmed
        );
        if confirmed && !fail_delete {
            assert!(store.inner.head(&previous).await.is_err());
        } else {
            assert_eq!(store.inner.get(&previous).await?.bytes().await?, bytes);
        }
        if published {
            let path = crate::table::metadata_loader::metadata_location_to_object_path(&pointer)?;
            let bytes = store.inner.get(&path).await?.bytes().await?;
            let committed = TableMetadata::from_json(&bytes).expect("metadata");
            assert_eq!(committed.metadata_log.len(), 1);
            assert_eq!(
                committed.metadata_log[0].metadata_file,
                url.join("metadata/v1.metadata.json")
                    .expect("base")
                    .as_str()
            );
        }
        assert_pointer_is_readable(&store, &catalog, &url).await;
    }
    Ok(())
}

#[tokio::test]
async fn unknown_cas_outcome_preserves_published_metadata_and_manifests() {
    let (store, catalog, ctx, url, context) = fixture(CasFault::LostAck, None).await;
    let error = commit_snapshot_operation(
        &ctx,
        &url,
        &[],
        Some(&context),
        operation(),
        output_schema(),
    )
    .await
    .expect_err("lost ack");
    assert!(
        error
            .to_string()
            .contains("injected lost pointer acknowledgement")
    );
    crate::io::test_store::assert_commit_retryability(&error, true);
    assert!(store.deletes.lock().expect("deletes").is_empty());
    assert_eq!(catalog.attempts.load(Ordering::SeqCst), 1);
    assert_pointer_is_readable(&store, &catalog, &url).await;
}

#[tokio::test]
async fn unique_metadata_upload_failures_never_reach_pointer_publication() {
    for fault in [
        PutFault::Reject,
        PutFault::Collision,
        PutFault::LostAckUnreadable,
    ] {
        let (store, catalog, ctx, url, context) = fixture(CasFault::None, Some(fault)).await;
        let before = store
            .inner
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .expect("list")
            .len();
        let error = commit_snapshot_operation(
            &ctx,
            &url,
            &[],
            Some(&context),
            operation(),
            output_schema(),
        )
        .await
        .expect_err("upload failure");
        crate::io::test_store::assert_commit_retryability(&error, false);
        assert!(
            matches!(&error, DataFusionError::External(source) if source.is::<object_store::Error>())
        );
        assert_eq!(catalog.attempts.load(Ordering::SeqCst), 0);
        let attempts = 1;
        let deletes = store.deletes.lock().expect("deletes").clone();
        assert_eq!(deletes.len(), attempts * 2);
        assert!(
            deletes
                .iter()
                .all(|path| !path.as_ref().ends_with(".metadata.json"))
        );
        // A failed Create is never owned, even if its acknowledgement was lost.
        let remaining = store
            .inner
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .expect("list");
        assert_eq!(
            remaining.len(),
            before + usize::from(matches!(fault, PutFault::LostAckUnreadable))
        );
        assert_pointer_is_readable(&store, &catalog, &url).await;
    }
}

#[tokio::test]
async fn exact_unique_metadata_readback_continues_to_pointer_publication() {
    let (store, catalog, ctx, url, context) =
        fixture(CasFault::None, Some(PutFault::LostAck)).await;
    let output = commit_snapshot_operation(
        &ctx,
        &url,
        &[],
        Some(&context),
        operation(),
        output_schema(),
    )
    .await
    .expect("exact metadata readback resolves the upload");
    assert_eq!(output.num_rows(), 1);
    assert_eq!(catalog.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(store.puts.load(Ordering::SeqCst), 4);
    assert!(store.deletes.lock().expect("deletes").is_empty());
    assert_pointer_is_readable(&store, &catalog, &url).await;
}

#[tokio::test]
async fn filesystem_pointer_errors_after_create_are_terminal() {
    for fault in [CasFault::Reject, CasFault::Conflicts(1), CasFault::LostAck] {
        let (store, catalog, ctx, url, mut context) = fixture(fault, None).await;
        context.commit = CommitAuthority::Filesystem;
        let error = commit_snapshot_operation(
            &ctx,
            &url,
            &[],
            Some(&context),
            operation(),
            output_schema(),
        )
        .await
        .expect_err("pointer update error");
        crate::io::test_store::assert_commit_retryability(&error, true);
        assert_eq!(catalog.attempts.load(Ordering::SeqCst), 1);
        assert_eq!(store.puts.load(Ordering::SeqCst), 3);
        assert!(store.deletes.lock().expect("deletes").is_empty());
        let reader = StoreContext::new(store.inner.clone(), &url).expect("store");
        let bytes = reader
            .prefixed
            .get(&object_store::path::Path::from("metadata/v2.metadata.json"))
            .await
            .expect("published version")
            .bytes()
            .await
            .expect("bytes");
        let metadata = TableMetadata::from_json(&bytes).expect("metadata");
        assert_ne!(metadata.current_snapshot_id, Some(10));
        let files = crate::table::files::collect_live_files(&reader, &metadata, 1, |f| {
            Ok(Some(f.file_path))
        })
        .await
        .expect("published files");
        assert_eq!(files.len(), 2);
        if !matches!(fault, CasFault::LostAck) {
            let source = match &error {
                DataFusionError::External(source) => Some(source),
                _ => None,
            }
            .expect("external error");
            let unknown = source
                .downcast_ref::<sail_common_datafusion::error::CommitStateUnknownError>()
                .expect("typed unknown");
            assert!(
                std::error::Error::source(unknown)
                    .expect("original error")
                    .is::<DataFusionError>()
            );
        }
    }
}

#[tokio::test]
async fn bootstrap_pointer_errors_preserve_publication_style_and_artifacts() {
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_plan::ExecutionPlan;
    use object_store::path::Path;
    use sail_common_datafusion::error::CommitStateUnknownError;

    use crate::operations::bootstrap::{NewTableMetadataStyle, bootstrap_empty_table_metadata};
    use crate::physical_plan::IcebergCommitExec;
    use crate::physical_plan::action_schema::{
        CommitMeta, encode_commit_meta, iceberg_action_schema,
    };
    use crate::spec::{PartitionSpec, Schema};

    // UUID new-table pointer initialization has a separate planning contract.
    for (style, empty_table_exists) in [
        (NewTableMetadataStyle::Hadoop, false),
        (NewTableMetadataStyle::Hadoop, true),
        (NewTableMetadataStyle::Uuid, true),
    ] {
        let hadoop = matches!(style, NewTableMetadataStyle::Hadoop);
        let faults = [
            CasFault::Reject,
            CasFault::Conflicts(1),
            CasFault::Conflicts(usize::MAX),
            CasFault::LostAck,
        ];
        for fault in faults {
            // A lasting conflict retries the whole commit of a UUID-style table.
            if !hadoop && matches!(fault, CasFault::Conflicts(usize::MAX)) {
                continue;
            }
            let url = url::Url::parse("memory://bucket/bootstrap-pointer/").expect("URL");
            let store = Arc::new(TestStore::new(Arc::new(
                object_store::memory::InMemory::new(),
            )));
            let reader = StoreContext::new(store.inner.clone(), &url).expect("reader");
            let schema = Schema::builder().build().expect("schema");
            let properties = vec![("format-version".to_string(), "2".to_string())];
            let pointer = if empty_table_exists {
                let empty = bootstrap_empty_table_metadata(
                    &url,
                    &reader,
                    schema.clone(),
                    PartitionSpec::unpartitioned_spec(),
                    &properties,
                    style,
                )
                .await
                .expect("empty table");
                url.join(&empty.metadata_file)
                    .expect("pointer URL")
                    .to_string()
            } else {
                String::new()
            };
            let old_pointer = pointer.clone();
            let (store, catalog, ctx, url, mut context) =
                pointer_fixture(fault, store, url, pointer);
            if hadoop {
                context.commit = CommitAuthority::Filesystem;
            } else {
                context.pointer = MetadataPointerAuthority::CatalogPropertyCas;
            }
            let actions = encode_commit_meta(CommitMeta {
                table_uri: url.to_string(),
                table_properties: properties,
                lakehouse_table: Some(context),
                schema: Some(schema),
                partition_spec: Some(PartitionSpec::unpartitioned_spec()),
                ..Default::default()
            })
            .expect("commit action");
            let input = MemorySourceConfig::try_new_exec(
                &[vec![actions]],
                iceberg_action_schema().expect("action schema"),
                None,
            )
            .expect("input");
            let commit = IcebergCommitExec::new(
                input,
                url.clone(),
                None,
                crate::operations::SnapshotUpdateKind::FastAppend,
            );
            let result = commit
                .execute(0, ctx)
                .expect("stream")
                .try_collect::<Vec<_>>()
                .await;
            let hint_reservations = usize::from(hadoop && !empty_table_exists);
            // Both Hadoop mirror updates and UUID catalog CAS commits retry a single conflict.
            if matches!(fault, CasFault::Conflicts(1)) {
                result.expect("commit published after a retry");
                assert_eq!(catalog.attempts.load(Ordering::SeqCst), 2);
                if hadoop {
                    assert!(store.artifact_deletes(&url, hint_reservations).is_empty());
                } else {
                    // UUID CAS conflict cleans up the unpublished metadata and manifest list.
                    assert!(!store.artifact_deletes(&url, hint_reservations).is_empty());
                }
                assert_ne!(*catalog.pointer.lock().expect("pointer"), old_pointer);
                continue;
            }
            let error = result.expect_err("pointer failure");
            crate::io::test_store::assert_commit_retryability(
                &error,
                hadoop || matches!(fault, CasFault::LostAck),
            );
            let attempts = if matches!(fault, CasFault::Conflicts(usize::MAX)) {
                crate::physical_plan::commit::commit_exec::MAX_COMMIT_RETRIES
            } else {
                1
            };
            assert_eq!(catalog.attempts.load(Ordering::SeqCst), attempts);
            assert!(store.artifact_deletes(&url, hint_reservations).is_empty());

            // The classifier must retain the exact typed provider failure through the wrapper.
            let source = match &error {
                DataFusionError::External(source) => Some(source),
                _ => None,
            }
            .expect("external error");
            let original = if hadoop {
                let unknown = source
                    .downcast_ref::<CommitStateUnknownError>()
                    .expect("unknown state");
                let original = std::error::Error::source(unknown)
                    .expect("original error")
                    .downcast_ref::<DataFusionError>()
                    .expect("original DataFusion error");
                match original {
                    DataFusionError::External(original) => Some(original.as_ref()),
                    _ => None,
                }
                .expect("catalog source")
            } else {
                source.as_ref()
            };
            let original = original
                .downcast_ref::<CatalogError>()
                .expect("catalog source");
            assert!(matches!(
                (fault, original),
                (CasFault::Reject, CatalogError::NotSupported(_))
                    | (CasFault::Conflicts(_), CatalogError::Conflict(_))
                    | (CasFault::LostAck, CatalogError::CommitStateUnknown(_))
            ));

            let objects = reader
                .prefixed
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .expect("objects");
            let metadata_files = objects
                .iter()
                .filter(|object| object.location.as_ref().ends_with(".metadata.json"))
                .collect::<Vec<_>>();
            assert_eq!(metadata_files.len(), 1 + usize::from(empty_table_exists));
            let published = metadata_files
                .iter()
                .find(|object| {
                    url.join(object.location.as_ref())
                        .expect("metadata URL")
                        .as_str()
                        != old_pointer
                })
                .expect("new metadata");
            let bytes = reader
                .prefixed
                .get(&published.location)
                .await
                .expect("published metadata")
                .bytes()
                .await
                .expect("bytes");
            let metadata = TableMetadata::from_json(&bytes).expect("readable metadata");
            let snapshot = metadata.current_snapshot().expect("first snapshot");
            if hadoop {
                let latest = crate::table::find_latest_metadata_file(&store.inner, &url)
                    .await
                    .expect("discover published metadata");
                let bytes =
                    crate::table::metadata_loader::load_metadata_file_bytes(&store.inner, &latest)
                        .await
                        .expect("discoverable bytes");
                assert_eq!(
                    TableMetadata::from_json(&bytes)
                        .expect("discoverable metadata")
                        .current_snapshot_id,
                    metadata.current_snapshot_id,
                );
            }
            let manifests = crate::io::load_manifest_list(&reader, snapshot.manifest_list())
                .await
                .expect("manifest list");
            assert!(manifests.entries().is_empty());
            // A new Hadoop hint also needs a temporary reservation.
            assert_eq!(store.puts.load(Ordering::SeqCst), 3 + hint_reservations);
            assert_eq!(objects.len(), 3 + usize::from(empty_table_exists));
            reader
                .prefixed
                .head(&Path::from("metadata/version-hint.text"))
                .await
                .expect("hint");
            let current_pointer = catalog.pointer.lock().expect("pointer").clone();
            if matches!(fault, CasFault::LostAck) {
                assert_eq!(
                    current_pointer,
                    url.join(published.location.as_ref())
                        .expect("published URL")
                        .to_string()
                );
            } else {
                assert_eq!(current_pointer, old_pointer);
            }
        }
    }
}

#[tokio::test]
async fn cancellation_before_and_during_cas_respects_publication_boundary() {
    for during_cas in [false, true] {
        let (store, catalog, ctx, url, context) = fixture(
            if during_cas {
                CasFault::Pause
            } else {
                CasFault::None
            },
            (!during_cas).then_some(PutFault::Pause),
        )
        .await;
        let before = store
            .inner
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .expect("list")
            .len();
        let task = tokio::spawn(async move {
            commit_snapshot_operation(
                &ctx,
                &url,
                &[],
                Some(&context),
                operation(),
                output_schema(),
            )
            .await
        });
        if during_cas {
            catalog.paused.notified().await;
        } else {
            store.paused.notified().await;
        }
        task.abort();
        assert!(task.await.expect_err("canceled").is_cancelled());
        if during_cas {
            assert!(store.deletes.lock().expect("deletes").is_empty());
            assert_eq!(
                store
                    .inner
                    .list(None)
                    .try_collect::<Vec<_>>()
                    .await
                    .expect("list")
                    .len(),
                before + 3
            );
        } else {
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if store
                        .inner
                        .list(None)
                        .try_collect::<Vec<_>>()
                        .await
                        .expect("list")
                        .len()
                        == before
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("cleanup completed");
            assert_eq!(store.deletes.lock().expect("deletes").len(), 2);
        }
    }
}
