// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeSet, HashMap};

use datafusion::arrow::array::RecordBatch;
use serde::Serialize;

use super::{InspectionState, history, timestamp_micros};
use crate::spec::inspection::detail_schema;
use crate::spec::{
    DeltaError, DeltaResult, TableFeature, clustering_columns as spec_clustering_columns,
    resolve_logical_path,
};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DetailRow<'a> {
    format: &'static str,
    id: &'a str,
    name: Option<&'a str>,
    description: Option<&'a str>,
    location: &'a str,
    created_at: Option<i64>,
    last_modified: i64,
    partition_columns: &'a [String],
    clustering_columns: Vec<String>,
    num_files: usize,
    size_in_bytes: i64,
    properties: &'a HashMap<String, String>,
    min_reader_version: i32,
    min_writer_version: i32,
    table_features: BTreeSet<&'a str>,
}

pub(super) async fn batch(state: &InspectionState) -> DeltaResult<RecordBatch> {
    let snapshot = &state.snapshot;
    let metadata = snapshot.metadata();
    let protocol = snapshot.protocol();
    let (reader_features, writer_features) = protocol.table_features_for_upgrade();
    let features = reader_features
        .iter()
        .chain(&writer_features)
        .map(TableFeature::as_str)
        .collect::<BTreeSet<_>>();
    let num_files_i64 = snapshot.num_files_if_known().ok_or_else(|| {
        DeltaError::generic("Delta table file count is unavailable for DESCRIBE DETAIL")
    })?;
    let num_files = usize::try_from(num_files_i64)
        .map_err(|_| DeltaError::generic("Delta table file count overflow"))?;
    let size = snapshot.table_size_bytes_if_known().ok_or_else(|| {
        DeltaError::generic("Delta table size is unavailable for DESCRIBE DETAIL")
    })?;
    let row = DetailRow {
        format: "delta",
        id: metadata.id(),
        name: state.table_name.as_deref().or(metadata.name()),
        description: metadata.description(),
        location: snapshot.table_url().as_str().trim_end_matches('/'),
        created_at: metadata.created_time().map(timestamp_micros).transpose()?,
        last_modified: history::last_modified(state).await?,
        partition_columns: metadata.partition_columns(),
        clustering_columns: clustering_columns(state)?,
        num_files,
        size_in_bytes: size,
        properties: metadata.configuration(),
        min_reader_version: protocol.min_reader_version(),
        min_writer_version: protocol.min_writer_version(),
        table_features: features,
    };
    serde_arrow::to_record_batch(detail_schema().fields(), &[row]).map_err(DeltaError::generic_err)
}

fn clustering_columns(state: &InspectionState) -> DeltaResult<Vec<String>> {
    let snapshot = &state.snapshot;
    let columns = spec_clustering_columns(snapshot.protocol(), snapshot.domain_metadata())?;
    if columns.is_empty() {
        return Ok(vec![]);
    }
    let mode = snapshot.effective_column_mapping_mode();
    let schema = snapshot.metadata().parse_schema()?;
    columns
        .iter()
        .map(|column| {
            let physical = column.path();
            let logical = resolve_logical_path(&schema, physical, mode).ok_or_else(|| {
                DeltaError::generic(format!(
                    "Clustering column {physical:?} is absent from the Delta schema"
                ))
            })?;
            Ok(logical
                .iter()
                .map(|part| {
                    if part.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
                        && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                    {
                        part.clone()
                    } else {
                        format!("`{}`", part.replace('`', "``"))
                    }
                })
                .collect::<Vec<_>>()
                .join("."))
        })
        .collect()
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::fmt;
    use std::sync::{Arc, Mutex};

    use datafusion::arrow::array::Int64Array;
    use futures::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    };
    use url::Url;

    use super::*;
    use crate::delta_log::{StorageConfig, default_logstore};
    use crate::snapshot::{DeltaSnapshot, DeltaSnapshotConfig};
    use crate::spec::{
        Action, Add, DataType, FileSizeHistogram, Metadata, PrimitiveType, Protocol, StructField,
        StructType, VersionChecksum, checksum_path, commit_path,
    };

    #[derive(Debug)]
    struct TrackingStore {
        inner: Arc<dyn ObjectStore>,
        gets: Arc<Mutex<Vec<String>>>,
        heads: Arc<Mutex<Vec<String>>>,
    }

    impl fmt::Display for TrackingStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "TrackingStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for TrackingStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if options.head {
                self.heads.lock().unwrap().push(location.to_string());
            } else {
                self.gets.lock().unwrap().push(location.to_string());
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[tokio::test]
    async fn detail_batch_reuses_crc_without_reading_commit_json() {
        let inner = Arc::new(InMemory::new());
        let gets = Arc::new(Mutex::new(Vec::new()));
        let heads = Arc::new(Mutex::new(Vec::new()));
        let store: Arc<dyn ObjectStore> = Arc::new(TrackingStore {
            inner: inner.clone(),
            gets: gets.clone(),
            heads: heads.clone(),
        });
        let url = Url::parse("memory:///detail_crc_test/").unwrap();
        let log_store = default_logstore(store.clone(), store.clone(), &url, &StorageConfig);

        let protocol = Protocol::new(1, 2, None, None);
        let schema = StructType::try_new(vec![StructField::new(
            "id",
            DataType::Primitive(PrimitiveType::Long),
            true,
        )])
        .unwrap();
        let metadata = Metadata::try_new(
            Some("detail_tbl".to_string()),
            None,
            schema,
            vec![],
            1_700_000_000_000,
            HashMap::new(),
        )
        .unwrap()
        .with_table_id("detail-table-id".to_string());
        let add1 = Add {
            path: "part-0.parquet".to_string(),
            partition_values: HashMap::new(),
            size: 1234,
            modification_time: 1_700_000_000_000,
            data_change: true,
            stats: None,
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
            commit_version: None,
            commit_timestamp: None,
        };
        let add2 = Add {
            path: "part-1.parquet".to_string(),
            size: 5678,
            ..add1.clone()
        };
        let commit_bytes = format!(
            "{}\n{}\n{}\n{}\n",
            serde_json::to_string(&Action::Protocol(protocol.clone())).unwrap(),
            serde_json::to_string(&Action::Metadata(metadata.clone())).unwrap(),
            serde_json::to_string(&Action::Add(add1)).unwrap(),
            serde_json::to_string(&Action::Add(add2)).unwrap(),
        );
        inner
            .put(&commit_path(0), commit_bytes.into())
            .await
            .unwrap();

        let crc = VersionChecksum {
            txn_id: Some("txn-0".to_string()),
            table_size_bytes: 1234 + 5678,
            num_files: 2,
            num_metadata: 1,
            num_protocol: 1,
            in_commit_timestamp_opt: None,
            set_transactions: None,
            domain_metadata: None,
            metadata: metadata.clone(),
            protocol: protocol.clone(),
            file_size_histogram: Some(FileSizeHistogram::from_file_sizes([1234, 5678]).unwrap()),
            all_files: None,
            num_deleted_records_opt: None,
            num_deletion_vectors_opt: None,
            deleted_record_counts_histogram_opt: None,
        };
        inner
            .put(&checksum_path(0), serde_json::to_vec(&crc).unwrap().into())
            .await
            .unwrap();

        let snapshot = Arc::new(
            DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig {
                    require_files: false,
                    require_transactions: false,
                    ..Default::default()
                },
                Some(0),
                None,
            )
            .await
            .unwrap(),
        );
        let state = InspectionState {
            snapshot,
            log_store,
            table_name: Some("sail.default.detail_tbl".to_string()),
        };
        let batch = batch(&state).await.unwrap();
        assert_eq!(batch.num_rows(), 1);
        let num_files = batch
            .column_by_name("numFiles")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        let size_in_bytes = batch
            .column_by_name("sizeInBytes")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(num_files, 2);
        assert_eq!(size_in_bytes, 1234 + 5678);

        let recorded_gets = gets.lock().unwrap().clone();
        let recorded_heads = heads.lock().unwrap().clone();
        assert!(
            recorded_gets.iter().any(|p| p.ends_with(".crc")),
            "expected .crc GET, got: {recorded_gets:?}"
        );
        assert!(
            recorded_gets.iter().all(|p| !p.ends_with(".json")),
            "expected zero commit .json GETs on .crc fast path, got: {recorded_gets:?}"
        );
        assert!(
            recorded_heads.iter().any(|p| p.ends_with(".json")),
            "expected HEAD on commit .json for lastModified, got: {recorded_heads:?}"
        );
    }

    #[tokio::test]
    async fn detail_load_state_without_usable_crc_replays_log_only_once() {
        use datafusion::common::Constraints;
        use datafusion::prelude::SessionContext;
        use sail_common_datafusion::datasource::SourceInfo;

        use crate::inspection::load_state;
        use crate::spec::inspection::DeltaInspectionType;

        for (case_name, corrupt_crc) in [("missing_crc", false), ("corrupt_crc", true)] {
            let inner = Arc::new(InMemory::new());
            let gets = Arc::new(Mutex::new(Vec::new()));
            let heads = Arc::new(Mutex::new(Vec::new()));
            let store: Arc<dyn ObjectStore> = Arc::new(TrackingStore {
                inner: inner.clone(),
                gets: gets.clone(),
                heads: heads.clone(),
            });
            let prefix = format!("detail_no_crc_{case_name}");
            let table_url = Url::parse(&format!("memory:///{prefix}/")).unwrap();
            let store_root = Url::parse("memory:///").unwrap();

            let protocol = Protocol::new(1, 2, None, None);
            let schema = StructType::try_new(vec![StructField::new(
                "id",
                DataType::Primitive(PrimitiveType::Long),
                true,
            )])
            .unwrap();
            let metadata = Metadata::try_new(
                Some("detail_no_crc_tbl".to_string()),
                None,
                schema,
                vec![],
                1_700_000_000_000,
                HashMap::new(),
            )
            .unwrap()
            .with_table_id(format!("detail-no-crc-{case_name}"));
            let add0 = Add {
                path: "part-0.parquet".to_string(),
                partition_values: HashMap::new(),
                size: 1200,
                modification_time: 1_700_000_000_000,
                data_change: true,
                stats: None,
                tags: None,
                deletion_vector: None,
                base_row_id: None,
                default_row_commit_version: None,
                clustering_provider: None,
                commit_version: None,
                commit_timestamp: None,
            };
            let add1 = Add {
                path: "part-1.parquet".to_string(),
                size: 3400,
                ..add0.clone()
            };
            let commit0_bytes = format!(
                "{}\n{}\n{}\n",
                serde_json::to_string(&Action::Protocol(protocol)).unwrap(),
                serde_json::to_string(&Action::Metadata(metadata)).unwrap(),
                serde_json::to_string(&Action::Add(add0)).unwrap(),
            );
            let commit1_bytes = format!("{}\n", serde_json::to_string(&Action::Add(add1)).unwrap());
            let commit0_path = Path::from(format!("{prefix}/{}", commit_path(0)));
            let commit1_path = Path::from(format!("{prefix}/{}", commit_path(1)));
            inner
                .put(&commit0_path, commit0_bytes.into())
                .await
                .unwrap();
            inner
                .put(&commit1_path, commit1_bytes.into())
                .await
                .unwrap();
            if corrupt_crc {
                let crc1_path = Path::from(format!("{prefix}/{}", checksum_path(1)));
                inner
                    .put(&crc1_path, "{not valid json".into())
                    .await
                    .unwrap();
            }

            let ctx = SessionContext::new();
            ctx.runtime_env().register_object_store(&store_root, store);
            let session = ctx.state();
            let info = SourceInfo {
                paths: vec![table_url.to_string()],
                lakehouse_table: None,
                schema: None,
                constraints: Constraints::default(),
                partition_by: vec![],
                bucket_by: None,
                sort_order: vec![],
                options: vec![],
                read_case_sensitive: false,
                snapshot_pins: None,
            };

            let state = load_state(&session, info, DeltaInspectionType::Detail)
                .await
                .unwrap();
            assert!(
                state.snapshot.has_loaded_files(),
                "{case_name}: fallback replay should record materialized files"
            );
            let detail_batch = batch(&state).await.unwrap();
            let num_files = detail_batch
                .column_by_name("numFiles")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0);
            let size_in_bytes = detail_batch
                .column_by_name("sizeInBytes")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0);
            assert_eq!(num_files, 2, "{case_name}");
            assert_eq!(size_in_bytes, 4600, "{case_name}");

            let recorded_gets = gets.lock().unwrap().clone();
            let commit0_reads = recorded_gets
                .iter()
                .filter(|p| p.ends_with("00000000000000000000.json"))
                .count();
            let commit1_reads = recorded_gets
                .iter()
                .filter(|p| p.ends_with("00000000000000000001.json"))
                .count();
            assert_eq!(
                commit0_reads, 1,
                "{case_name}: expected single replay of v0 commit, got GETs: {recorded_gets:?}"
            );
            assert_eq!(
                commit1_reads, 1,
                "{case_name}: expected single replay of v1 commit, got GETs: {recorded_gets:?}"
            );
        }
    }
}
