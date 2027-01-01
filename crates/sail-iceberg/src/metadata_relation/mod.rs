// SPDX-License-Identifier: Apache-2.0

//! Iceberg metadata relations.

pub(crate) mod entries;
pub(crate) mod files;
mod history;
mod kind;
pub(crate) mod manifests;
mod metadata_log_entries;
mod partitions;
pub(crate) mod position_deletes;
mod provider;
mod refs;
mod snapshots;
mod time;

pub(crate) use kind::IcebergMetadataRelationType;
#[cfg(test)]
pub(crate) use provider::metadata_relation_provider;
pub(crate) use provider::metadata_relation_provider_for_table;

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, BooleanArray, Int64Array, StringArray};
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::Result;

    use super::{
        IcebergMetadataRelationType, history, manifests, metadata_log_entries, refs, snapshots,
    };
    use crate::spec::{
        FormatVersion, ManifestContentType, ManifestFile, MetadataLog, Operation, PartitionSpec,
        Schema, Snapshot, SnapshotLog, SnapshotReference, SnapshotRetention, Summary,
        TableMetadata,
    };

    fn snapshot(
        snapshot_id: i64,
        parent_snapshot_id: Option<i64>,
        sequence_number: i64,
        timestamp_ms: i64,
    ) -> Snapshot {
        let mut builder = Snapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_sequence_number(sequence_number)
            .with_timestamp_ms(timestamp_ms)
            .with_manifest_list(format!("file:///table/metadata/{snapshot_id}.avro"))
            .with_schema_id(7)
            .with_summary(Summary::new(Operation::Append).with_property("added-records", "1"));
        if let Some(parent_snapshot_id) = parent_snapshot_id {
            builder = builder.with_parent_snapshot_id(parent_snapshot_id);
        }
        builder.build().expect("valid test snapshot")
    }

    fn table_metadata() -> TableMetadata {
        let schema = Schema::builder()
            .with_schema_id(7)
            .build()
            .expect("valid test schema");
        TableMetadata {
            format_version: FormatVersion::V2,
            table_uuid: None,
            location: "file:///table".to_string(),
            last_sequence_number: 3,
            last_updated_ms: 2_000,
            last_column_id: 0,
            schemas: vec![schema],
            current_schema_id: 7,
            partition_specs: vec![PartitionSpec::unpartitioned_spec()],
            default_spec_id: 0,
            last_partition_id: 999,
            properties: HashMap::new(),
            current_snapshot_id: Some(20),
            next_row_id: None,
            encryption_keys: vec![],
            snapshots: vec![
                snapshot(10, None, 1, 1_000),
                snapshot(30, Some(10), 2, 1_500),
                snapshot(20, Some(10), 3, 2_000),
            ],
            snapshot_log: vec![
                SnapshotLog {
                    timestamp_ms: 1_000,
                    snapshot_id: 10,
                },
                SnapshotLog {
                    timestamp_ms: 1_500,
                    snapshot_id: 30,
                },
                SnapshotLog {
                    timestamp_ms: 2_000,
                    snapshot_id: 20,
                },
            ],
            metadata_log: vec![MetadataLog {
                timestamp_ms: 500,
                metadata_file: "file:///table/metadata/v1.metadata.json".to_string(),
            }],
            sort_orders: vec![],
            default_sort_order_id: None,
            refs: HashMap::from([
                (
                    "main".to_string(),
                    SnapshotReference {
                        snapshot_id: 20,
                        retention: SnapshotRetention::Branch {
                            min_snapshots_to_keep: Some(2),
                            max_snapshot_age_ms: Some(4_000),
                            max_ref_age_ms: Some(5_000),
                        },
                    },
                ),
                (
                    "release".to_string(),
                    SnapshotReference {
                        snapshot_id: 30,
                        retention: SnapshotRetention::Tag {
                            max_ref_age_ms: Some(6_000),
                        },
                    },
                ),
            ]),
            statistics: vec![],
            partition_statistics: vec![],
        }
    }

    #[tokio::test]
    async fn files_scan_is_lazy_pinned_and_partitioned_on_workers() -> Result<()> {
        use std::sync::Arc;

        use bytes::Bytes;
        use datafusion::common::DataFusionError;
        use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
        use datafusion::prelude::{SessionConfig, SessionContext};
        use futures::TryStreamExt;
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::path::Path;
        use url::Url;

        use super::metadata_relation_provider;
        use crate::io::StoreContext;
        use crate::physical_plan::IcebergMetadataRelationExec;
        use crate::spec::manifest_list::ManifestListWriter;
        use crate::spec::{
            DataFile, ManifestEntry, ManifestMetadata, ManifestStatus, ManifestWriter,
        };

        let url = Url::parse("memory://bucket/table").expect("table URL");
        let store = Arc::new(InMemory::new());
        let storage = StoreContext::new(store.clone(), &url)?;
        let mut metadata = table_metadata();
        metadata.location = url.to_string();
        metadata
            .snapshots
            .last_mut()
            .expect("current snapshot")
            .manifest_list = "metadata/current.avro".to_string();
        let mut list = ManifestListWriter::new();
        let mut manifest_bytes = vec![];
        for group in 0..2 {
            let mut writer = ManifestWriter::new(
                Some(20),
                None,
                ManifestMetadata::new(
                    Arc::new(metadata.schemas[0].clone()),
                    7,
                    PartitionSpec::unpartitioned_spec(),
                    FormatVersion::V2,
                    ManifestContentType::Data,
                ),
            );
            for index in 0..3 {
                let file: DataFile = serde_json::from_value(serde_json::json!({
                    "content": "DATA", "file_path": format!("data/{group}-{index}.parquet"),
                    "file_format": "PARQUET", "partition": [], "record_count": 10,
                    "file_size_in_bytes": 100, "partition_spec_id": 0
                }))
                .expect("data file");
                let status = if index == 2 {
                    ManifestStatus::Deleted
                } else {
                    ManifestStatus::Added
                };
                writer.add_entry(ManifestEntry::new(status, Some(20), Some(3), Some(3), file));
            }
            let path = format!("metadata/m{group}.avro");
            list.append(
                writer
                    .clone()
                    .into_manifest_file(path.clone(), 3, 20)
                    .expect("descriptor"),
            );
            manifest_bytes.push((
                path,
                writer.finish().to_avro_bytes_v2().expect("manifest bytes"),
            ));
        }
        storage
            .prefixed
            .put(
                &Path::from("metadata/current.avro"),
                Bytes::from(list.to_bytes(FormatVersion::V2).expect("manifest list")).into(),
            )
            .await?;
        storage
            .prefixed
            .put(
                &Path::from("metadata/v1.metadata.json"),
                Bytes::from(metadata.to_json().expect("metadata JSON")).into(),
            )
            .await?;

        let config = SessionConfig::new()
            .with_target_partitions(2)
            .with_batch_size(1);
        let driver = SessionContext::new_with_config(config.clone());
        driver.register_object_store(&url, store.clone());
        let provider = metadata_relation_provider(
            &driver.state(),
            url.clone(),
            Some("memory://bucket/table/metadata/v1.metadata.json".to_string()),
            IcebergMetadataRelationType::Files,
            &crate::options::r#gen::IcebergReadOptions::resolve_option_layers(vec![])
                .expect("default options"),
        )
        .await?;
        // The metadata target combines the two manifests even when the data target is tiny.
        let options = crate::options::r#gen::IcebergReadOptions::resolve_option_layers(vec![
            sail_common_datafusion::datasource::OptionLayer::TablePropertyList {
                items: vec![
                    ("read.split.metadata-target-size".into(), "16777216".into()),
                    ("read.split.target-size".into(), "1".into()),
                ],
            },
        ])?;
        let combined = metadata_relation_provider(
            &driver.state(),
            url.clone(),
            Some("memory://bucket/table/metadata/v1.metadata.json".to_string()),
            IcebergMetadataRelationType::Files,
            &options,
        )
        .await?;
        let plan = combined
            .scan(&driver.state(), Some(&[1, 5]), &[], None)
            .await?;
        assert_eq!(plan.output_partitioning().partition_count(), 1);

        // Manifests do not exist until after planning.
        let plan = provider
            .scan(&driver.state(), Some(&[1, 5]), &[], None)
            .await?;
        assert_eq!(plan.output_partitioning().partition_count(), 2);
        let scan = plan
            .downcast_ref::<IcebergMetadataRelationExec>()
            .expect("metadata operator");
        let plan = IcebergMetadataRelationExec::try_from_serialized(
            scan.original_schema().clone(),
            &scan.serialized_scan()?,
        )?;
        for (path, bytes) in manifest_bytes {
            storage
                .prefixed
                .put(&Path::from(path), Bytes::from(bytes).into())
                .await?;
        }
        // A newer version and a missing manifest list must not rebind the planned scan.
        metadata.current_snapshot_id = None;
        metadata.snapshots.clear();
        storage
            .prefixed
            .put(
                &Path::from("metadata/v2.metadata.json"),
                Bytes::from(metadata.to_json().expect("new metadata JSON")).into(),
            )
            .await?;
        storage
            .prefixed
            .delete(&Path::from("metadata/current.avro"))
            .await?;
        let worker = SessionContext::new_with_config(config);
        worker.register_object_store(&url, store);
        let mut paths = vec![];
        for partition in 0..2 {
            let batches: Vec<_> = plan
                .execute(partition, worker.task_ctx())?
                .try_collect()
                .await?;
            assert_eq!(batches.len(), 2);
            for batch in batches {
                assert_eq!((batch.num_rows(), batch.num_columns()), (1, 2));
                paths.push(
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .expect("paths")
                        .value(0)
                        .to_string(),
                );
            }
        }
        paths.sort();
        assert_eq!(
            paths,
            [
                "data/0-0.parquet",
                "data/0-1.parquet",
                "data/1-0.parquet",
                "data/1-1.parquet"
            ]
        );
        assert!(plan.execute(2, worker.task_ctx()).is_err());

        let mut scan: serde_json::Value = serde_json::from_str(&plan.serialized_scan()?)
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        scan["source"]["ManifestEntries"]["selection"]["statuses"] = serde_json::json!(["DELETED"]);
        let deleted_plan = IcebergMetadataRelationExec::try_from_serialized(
            plan.original_schema().clone(),
            &scan.to_string(),
        )?;
        let deleted = deleted_plan
            .execute(0, worker.task_ctx())?
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(
            deleted.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            1
        );
        assert_eq!(
            deleted[0]
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("deleted path")
                .value(0),
            "data/0-2.parquet"
        );
        scan["source"]["ManifestEntries"]["selection"]["statuses"] =
            serde_json::json!(["ADDED", "EXISTING"]);
        scan["projection"] = serde_json::json!([]);
        let count_plan = IcebergMetadataRelationExec::try_from_serialized(
            plan.original_schema().clone(),
            &scan.to_string(),
        )?;
        let batches: Vec<_> = count_plan
            .execute(0, worker.task_ctx())?
            .try_collect()
            .await?;
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            2
        );
        assert!(batches.iter().all(|batch| batch.num_columns() == 0));

        scan["limit"] = serde_json::json!(0);
        let limit_plan = IcebergMetadataRelationExec::try_from_serialized(
            plan.original_schema().clone(),
            &scan.to_string(),
        )?;
        storage
            .prefixed
            .delete(&Path::from("metadata/v1.metadata.json"))
            .await?;
        assert!(
            limit_plan
                .execute(0, worker.task_ctx())?
                .try_collect::<Vec<_>>()
                .await?
                .is_empty()
        );
        Ok(())
    }

    #[tokio::test]
    async fn manifest_scope_deduplicates_all_snapshots_and_filters_content() -> Result<()> {
        use std::sync::Arc;

        use bytes::Bytes;
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::path::Path;
        use url::Url;

        use crate::io::StoreContext;
        use crate::spec::manifest_list::ManifestListWriter;
        use crate::table::files::{ManifestScope, SnapshotScope, scan_manifests};

        let storage = StoreContext::new(
            Arc::new(InMemory::new()),
            &Url::parse("memory://bucket/table").expect("URL"),
        )?;
        let mut metadata = table_metadata();
        for snapshot in &metadata.snapshots {
            let mut list = ManifestListWriter::new();
            for (path, content) in [
                ("shared.avro".to_string(), ManifestContentType::Data),
                (
                    format!("delete-{}.avro", snapshot.snapshot_id()),
                    ManifestContentType::Deletes,
                ),
            ] {
                list.append(
                    ManifestFile::builder()
                        .with_manifest_path(path)
                        .with_manifest_length(100)
                        .with_partition_spec_id(0)
                        .with_content(content)
                        .with_sequence_number(1)
                        .with_min_sequence_number(1)
                        .with_added_snapshot_id(10)
                        .with_file_counts(1, 0, 0)
                        .with_row_counts(1, 0, 0)
                        .build()
                        .expect("manifest"),
                );
            }
            let (store, path) = storage.resolve(snapshot.manifest_list())?;
            store
                .put(
                    &Path::from(path.as_ref()),
                    Bytes::from(list.to_bytes(FormatVersion::V2).expect("list")).into(),
                )
                .await?;
        }
        for (snapshots, content, expected) in [
            (
                SnapshotScope::Current,
                None,
                vec!["shared.avro", "delete-20.avro"],
            ),
            (
                SnapshotScope::All,
                None,
                vec![
                    "shared.avro",
                    "delete-10.avro",
                    "delete-30.avro",
                    "delete-20.avro",
                ],
            ),
            (
                SnapshotScope::All,
                Some(ManifestContentType::Data),
                vec!["shared.avro"],
            ),
        ] {
            let manifests =
                scan_manifests(&storage, &metadata, &ManifestScope { snapshots, content }).await?;
            assert_eq!(
                manifests
                    .iter()
                    .map(|manifest| manifest.manifest_path.as_str())
                    .collect::<Vec<_>>(),
                expected
            );
        }
        metadata.current_snapshot_id = None;
        metadata.refs.remove("main");
        assert!(
            scan_manifests(
                &storage,
                &metadata,
                &ManifestScope {
                    snapshots: SnapshotScope::Current,
                    content: None
                }
            )
            .await?
            .is_empty()
        );
        Ok(())
    }

    #[test]
    fn recognizes_all_iceberg_metadata_table_names_case_insensitively() {
        let names = [
            "entries",
            "files",
            "data_files",
            "delete_files",
            "history",
            "metadata_log_entries",
            "snapshots",
            "refs",
            "manifests",
            "partitions",
            "all_data_files",
            "all_delete_files",
            "all_files",
            "all_manifests",
            "all_entries",
            "position_deletes",
        ];
        assert_eq!(
            IcebergMetadataRelationType::ALL
                .iter()
                .copied()
                .map(IcebergMetadataRelationType::name)
                .collect::<Vec<_>>(),
            names
        );
        for name in names {
            let relation_type = IcebergMetadataRelationType::parse(&name.to_ascii_uppercase())
                .expect("recognized Iceberg metadata table");
            assert_eq!(relation_type.name(), name);
        }
        assert_eq!(IcebergMetadataRelationType::parse("unknown_relation"), None);
    }

    #[test]
    fn implemented_metadata_tables_are_supported() {
        for relation_type in IcebergMetadataRelationType::ALL {
            assert!(
                relation_type.is_supported(),
                "expected '{}' to be supported",
                relation_type.name()
            );
        }
        for name in [
            "entries",
            "files",
            "data_files",
            "delete_files",
            "manifests",
            "partitions",
            "position_deletes",
        ] {
            assert!(
                IcebergMetadataRelationType::parse(name)
                    .expect("recognized snapshot-scoped metadata table")
                    .supports_time_travel()
            );
        }
        for name in [
            "history",
            "metadata_log_entries",
            "snapshots",
            "refs",
            "all_data_files",
            "all_delete_files",
            "all_files",
            "all_manifests",
            "all_entries",
        ] {
            assert!(
                !IcebergMetadataRelationType::parse(name)
                    .expect("recognized table-level metadata table")
                    .supports_time_travel()
            );
        }
    }

    #[test]
    fn builds_spark_compatible_static_metadata_rows() -> Result<()> {
        let metadata = table_metadata();

        let snapshots = snapshots::batch(&metadata)?;
        assert_eq!(snapshots.num_rows(), 3);
        assert_eq!(
            snapshots
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            vec![
                "committed_at",
                "snapshot_id",
                "parent_id",
                "operation",
                "manifest_list",
                "summary"
            ]
        );
        assert!(matches!(
            snapshots.column(5).data_type(),
            DataType::Map(_, false)
        ));

        let history = history::batch(&metadata)?;
        let ancestors = history
            .column(3)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("boolean ancestor column");
        assert_eq!(
            (0..ancestors.len())
                .map(|index| ancestors.value(index))
                .collect::<Vec<_>>(),
            vec![true, false, true]
        );

        let refs = refs::batch(&metadata)?;
        let names = refs
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string ref name column");
        let types = refs
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string ref type column");
        assert_eq!(names.value(0), "main");
        assert_eq!(types.value(0), "BRANCH");
        assert_eq!(names.value(1), "release");
        assert_eq!(types.value(1), "TAG");

        let metadata_log =
            metadata_log_entries::batch(&metadata, "file:///table/metadata/v2.metadata.json")?;
        assert_eq!(metadata_log.num_rows(), 2);
        let latest_snapshot_ids = metadata_log
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("snapshot id column");
        assert!(latest_snapshot_ids.is_null(0));
        assert_eq!(latest_snapshot_ids.value(1), 20);
        Ok(())
    }

    #[test]
    fn builds_spark_compatible_manifest_rows() -> Result<()> {
        let metadata = table_metadata();
        let data_manifest = ManifestFile::builder()
            .with_manifest_path("file:///table/metadata/data.avro")
            .with_manifest_length(100)
            .with_partition_spec_id(0)
            .with_content(ManifestContentType::Data)
            .with_sequence_number(3)
            .with_min_sequence_number(1)
            .with_added_snapshot_id(20)
            .with_file_counts(2, 3, 1)
            .build()
            .expect("valid data manifest");
        let delete_manifest = ManifestFile::builder()
            .with_manifest_path("file:///table/metadata/deletes.avro")
            .with_manifest_length(80)
            .with_partition_spec_id(0)
            .with_content(ManifestContentType::Deletes)
            .with_sequence_number(3)
            .with_min_sequence_number(3)
            .with_added_snapshot_id(20)
            .with_file_counts(4, 0, 0)
            .build()
            .expect("valid delete manifest");

        let batch =
            manifests::batch_from_manifest_files(&metadata, &[data_manifest, delete_manifest])?;

        assert_eq!(batch.num_rows(), 2);
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            vec![
                "content",
                "path",
                "length",
                "partition_spec_id",
                "added_snapshot_id",
                "added_data_files_count",
                "existing_data_files_count",
                "deleted_data_files_count",
                "added_delete_files_count",
                "existing_delete_files_count",
                "deleted_delete_files_count",
                "partition_summaries",
            ]
        );
        let added_data = batch
            .column(5)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int32Array>()
            .expect("added data count column");
        let added_deletes = batch
            .column(8)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int32Array>()
            .expect("added delete count column");
        assert_eq!((added_data.value(0), added_data.value(1)), (2, 0));
        assert_eq!((added_deletes.value(0), added_deletes.value(1)), (0, 4));
        Ok(())
    }

    #[test]
    fn all_manifests_preserves_missing_statistics() -> Result<()> {
        let manifest = ManifestFile::builder()
            .with_manifest_path("file:///table/metadata/legacy.avro")
            .with_manifest_length(100)
            .with_partition_spec_id(0)
            .with_content(ManifestContentType::Data)
            .with_sequence_number(0)
            .with_min_sequence_number(0)
            .with_added_snapshot_id(20)
            .build()
            .expect("valid manifest without statistics");
        let batch =
            manifests::batch_from_snapshot_manifest_files(&table_metadata(), &[(20, manifest)])?;
        for name in [
            "added_data_files_count",
            "existing_data_files_count",
            "deleted_data_files_count",
            "partition_summaries",
        ] {
            assert!(
                batch
                    .column_by_name(name)
                    .expect("statistics column")
                    .is_null(0)
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn all_metadata_tables_and_time_travel_work_end_to_end() -> Result<()> {
        use std::sync::Arc;

        use bytes::Bytes;
        use datafusion::arrow::array::{
            Int32Array, RecordBatch, StructArray, TimestampMicrosecondArray,
        };
        use datafusion::arrow::datatypes::{Field, Schema as ArrowSchema};
        use datafusion::prelude::{SessionConfig, SessionContext};
        use futures::TryStreamExt;
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::path::Path;
        use parquet::arrow::ArrowWriter;
        use sail_common_datafusion::datasource::OptionLayer;
        use url::Url;

        use super::metadata_relation_provider;
        use crate::io::StoreContext;
        use crate::options::r#gen::IcebergReadOptions;
        use crate::spec::manifest_list::ManifestListWriter;
        use crate::spec::types::values::{Literal, PrimitiveLiteral};
        use crate::spec::types::{NestedField, PrimitiveType, Type};
        use crate::spec::{
            DataContentType, DataFile, DataFileFormat, ManifestEntry, ManifestMetadata,
            ManifestStatus, ManifestWriter, PartitionSpec, Transform,
        };

        let url = Url::parse("memory://bucket/partitioned").expect("table URL");
        let store = Arc::new(InMemory::new());
        let storage = StoreContext::new(store.clone(), &url)?;

        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "p",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .expect("schema");

        let spec = PartitionSpec::builder()
            .with_spec_id(0)
            .add_field_with_id(2, 1000, "p", Transform::Identity)
            .build();

        let mut metadata = TableMetadata {
            format_version: FormatVersion::V2,
            table_uuid: None,
            location: url.to_string(),
            last_sequence_number: 2,
            last_updated_ms: 2_000,
            last_column_id: 2,
            schemas: vec![schema.clone()],
            current_schema_id: 0,
            partition_specs: vec![spec.clone()],
            default_spec_id: 0,
            last_partition_id: 1000,
            properties: HashMap::new(),
            current_snapshot_id: Some(20),
            next_row_id: None,
            encryption_keys: vec![],
            snapshots: vec![
                Snapshot::builder()
                    .with_snapshot_id(10)
                    .with_sequence_number(1)
                    .with_timestamp_ms(1_000)
                    .with_manifest_list("metadata/snap10.avro".to_string())
                    .with_schema_id(0)
                    .with_summary(Summary::new(Operation::Append))
                    .build()
                    .expect("snap10"),
                Snapshot::builder()
                    .with_snapshot_id(20)
                    .with_parent_snapshot_id(10)
                    .with_sequence_number(2)
                    .with_timestamp_ms(2_000)
                    .with_manifest_list("metadata/snap20.avro".to_string())
                    .with_schema_id(0)
                    .with_summary(Summary::new(Operation::Overwrite))
                    .build()
                    .expect("snap20"),
            ],
            snapshot_log: vec![
                SnapshotLog {
                    timestamp_ms: 1_000,
                    snapshot_id: 10,
                },
                SnapshotLog {
                    timestamp_ms: 2_000,
                    snapshot_id: 20,
                },
            ],
            metadata_log: vec![],
            sort_orders: vec![],
            default_sort_order_id: None,
            refs: HashMap::from([
                (
                    "main".to_string(),
                    SnapshotReference {
                        snapshot_id: 20,
                        retention: SnapshotRetention::Branch {
                            min_snapshots_to_keep: None,
                            max_snapshot_age_ms: None,
                            max_ref_age_ms: None,
                        },
                    },
                ),
                (
                    "v1".to_string(),
                    SnapshotReference {
                        snapshot_id: 10,
                        retention: SnapshotRetention::Tag {
                            max_ref_age_ms: None,
                        },
                    },
                ),
            ]),
            statistics: vec![],
            partition_statistics: vec![],
        };

        let make_file = |content: DataContentType,
                         path: &str,
                         part: &str,
                         record_count: u64,
                         file_size: u64|
         -> DataFile {
            let mut file: DataFile = serde_json::from_value(serde_json::json!({
                "content": match content {
                    DataContentType::Data => "DATA",
                    DataContentType::PositionDeletes => "POSITIONDELETES",
                    DataContentType::EqualityDeletes => "EQUALITYDELETES",
                },
                "file_path": path,
                "file_format": "PARQUET",
                "partition": [],
                "record_count": record_count,
                "file_size_in_bytes": file_size,
                "partition_spec_id": 0,
            }))
            .expect("data file");
            file.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::String(
                part.to_string(),
            )))];
            if content == DataContentType::EqualityDeletes {
                file.equality_ids = vec![1];
            }
            file
        };

        // Write a real Parquet position delete file for data/p_a_1.parquet at positions 0 and 3.
        let pos_del_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("file_path", DataType::Utf8, false),
            Field::new("pos", DataType::Int64, false),
        ]));
        let pos_del_batch = RecordBatch::try_new(
            pos_del_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![
                    "data/p_a_1.parquet",
                    "data/p_a_1.parquet",
                ])),
                Arc::new(Int64Array::from(vec![0, 3])),
            ],
        )?;
        let mut pos_del_buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut pos_del_buf, pos_del_schema, None)?;
            writer.write(&pos_del_batch)?;
            writer.close()?;
        }
        let pos_del_size = pos_del_buf.len() as u64;
        storage
            .prefixed
            .put(
                &Path::from("data/pos_del_a.parquet"),
                Bytes::from(pos_del_buf).into(),
            )
            .await?;

        let f_a1 = make_file(DataContentType::Data, "data/p_a_1.parquet", "a", 10, 100);
        let f_b1 = make_file(DataContentType::Data, "data/p_b_1.parquet", "b", 20, 200);
        let f_a2 = make_file(DataContentType::Data, "data/p_a_2.parquet", "a", 30, 300);
        let f_pos = make_file(
            DataContentType::PositionDeletes,
            "data/pos_del_a.parquet",
            "a",
            2,
            pos_del_size,
        );
        let f_eq = make_file(
            DataContentType::EqualityDeletes,
            "data/eq_del_a.parquet",
            "a",
            1,
            40,
        );

        // m1.avro (snapshot 10): Added p_a_1, Added p_b_1
        let mut m1 = ManifestWriter::new(
            Some(10),
            None,
            ManifestMetadata::new(
                Arc::new(schema.clone()),
                0,
                spec.clone(),
                FormatVersion::V2,
                ManifestContentType::Data,
            ),
        );
        m1.add_entry(ManifestEntry::new(
            ManifestStatus::Added,
            Some(10),
            Some(1),
            Some(1),
            f_a1.clone(),
        ));
        m1.add_entry(ManifestEntry::new(
            ManifestStatus::Added,
            Some(10),
            Some(1),
            Some(1),
            f_b1.clone(),
        ));
        let m1_desc = m1
            .clone()
            .into_manifest_file("metadata/m1.avro".into(), 1, 10)
            .expect("m1 desc");
        storage
            .prefixed
            .put(
                &Path::from("metadata/m1.avro"),
                Bytes::from(m1.finish().to_avro_bytes_v2().expect("m1 bytes")).into(),
            )
            .await?;

        // m2.avro (snapshot 20): Existing p_a_1, Deleted p_b_1, Added p_a_2
        let mut m2 = ManifestWriter::new(
            Some(20),
            None,
            ManifestMetadata::new(
                Arc::new(schema.clone()),
                0,
                spec.clone(),
                FormatVersion::V2,
                ManifestContentType::Data,
            ),
        );
        m2.add_entry(ManifestEntry::new(
            ManifestStatus::Existing,
            Some(10),
            Some(1),
            Some(1),
            f_a1.clone(),
        ));
        m2.add_entry(ManifestEntry::new(
            ManifestStatus::Deleted,
            Some(20),
            Some(1),
            Some(1),
            f_b1.clone(),
        ));
        m2.add_entry(ManifestEntry::new(
            ManifestStatus::Added,
            Some(20),
            Some(2),
            Some(2),
            f_a2.clone(),
        ));
        let m2_desc = m2
            .clone()
            .into_manifest_file("metadata/m2.avro".into(), 2, 20)
            .expect("m2 desc");
        storage
            .prefixed
            .put(
                &Path::from("metadata/m2.avro"),
                Bytes::from(m2.finish().to_avro_bytes_v2().expect("m2 bytes")).into(),
            )
            .await?;

        // d2.avro (snapshot 20): Added pos_del_a, Added eq_del_a
        let mut d2 = ManifestWriter::new(
            Some(20),
            None,
            ManifestMetadata::new(
                Arc::new(schema.clone()),
                0,
                spec.clone(),
                FormatVersion::V2,
                ManifestContentType::Deletes,
            ),
        );
        d2.add_entry(ManifestEntry::new(
            ManifestStatus::Added,
            Some(20),
            Some(2),
            Some(2),
            f_pos.clone(),
        ));
        d2.add_entry(ManifestEntry::new(
            ManifestStatus::Added,
            Some(20),
            Some(2),
            Some(2),
            f_eq.clone(),
        ));
        let d2_desc = d2
            .clone()
            .into_manifest_file("metadata/d2.avro".into(), 2, 20)
            .expect("d2 desc");
        storage
            .prefixed
            .put(
                &Path::from("metadata/d2.avro"),
                Bytes::from(d2.finish().to_avro_bytes_v2().expect("d2 bytes")).into(),
            )
            .await?;

        // Manifest lists
        let mut list10 = ManifestListWriter::new();
        list10.append(m1_desc);
        storage
            .prefixed
            .put(
                &Path::from("metadata/snap10.avro"),
                Bytes::from(list10.to_bytes(FormatVersion::V2).expect("list10")).into(),
            )
            .await?;

        let mut list20 = ManifestListWriter::new();
        list20.append(m2_desc);
        list20.append(d2_desc);
        storage
            .prefixed
            .put(
                &Path::from("metadata/snap20.avro"),
                Bytes::from(list20.to_bytes(FormatVersion::V2).expect("list20")).into(),
            )
            .await?;

        let metadata_loc = format!("{url}/metadata/v2.metadata.json");
        storage
            .prefixed
            .put(
                &Path::from("metadata/v2.metadata.json"),
                Bytes::from(metadata.to_json().expect("metadata json")).into(),
            )
            .await?;

        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_target_partitions(2)
                .with_batch_size(1),
        );
        ctx.register_object_store(&url, store.clone());

        let query_relation = |relation: IcebergMetadataRelationType,
                              opts: Vec<(String, String)>| {
            let ctx = ctx.clone();
            let url = url.clone();
            let metadata_loc = metadata_loc.clone();
            async move {
                let options =
                    IcebergReadOptions::resolve_option_layers(vec![OptionLayer::OptionList {
                        items: opts,
                    }])
                    .expect("options");
                let provider = metadata_relation_provider(
                    &ctx.state(),
                    url,
                    Some(metadata_loc),
                    relation,
                    &options,
                )
                .await?;
                let plan = provider.scan(&ctx.state(), None, &[], None).await?;
                let mut batches = vec![];
                for p in 0..plan.properties().partitioning.partition_count() {
                    let part_batches: Vec<RecordBatch> =
                        plan.execute(p, ctx.task_ctx())?.try_collect().await?;
                    batches.extend(part_batches);
                }
                Ok::<Vec<RecordBatch>, datafusion::common::DataFusionError>(batches)
            }
        };

        let collect_strings = |batches: &[RecordBatch], col_name: &str| -> Vec<String> {
            let mut out = vec![];
            for batch in batches {
                let arr = batch
                    .column_by_name(col_name)
                    .expect("column")
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("string array");
                for i in 0..arr.len() {
                    out.push(arr.value(i).to_string());
                }
            }
            out.sort();
            out
        };

        // 1. data_files (current)
        let batches = query_relation(IcebergMetadataRelationType::DataFiles, vec![]).await?;
        assert_eq!(
            collect_strings(&batches, "file_path"),
            vec!["data/p_a_1.parquet", "data/p_a_2.parquet"]
        );

        // 2. delete_files (current)
        let batches = query_relation(IcebergMetadataRelationType::DeleteFiles, vec![]).await?;
        assert_eq!(
            collect_strings(&batches, "file_path"),
            vec!["data/eq_del_a.parquet", "data/pos_del_a.parquet"]
        );

        // 3. all_data_files (across snap 10 and 20)
        let batches = query_relation(IcebergMetadataRelationType::AllDataFiles, vec![]).await?;
        assert_eq!(
            collect_strings(&batches, "file_path"),
            vec![
                "data/p_a_1.parquet",
                "data/p_a_1.parquet",
                "data/p_a_2.parquet",
                "data/p_b_1.parquet",
            ]
        );

        // 4. all_delete_files
        let batches = query_relation(IcebergMetadataRelationType::AllDeleteFiles, vec![]).await?;
        assert_eq!(
            collect_strings(&batches, "file_path"),
            vec!["data/eq_del_a.parquet", "data/pos_del_a.parquet"]
        );

        // 5. all_files
        let batches = query_relation(IcebergMetadataRelationType::AllFiles, vec![]).await?;
        assert_eq!(
            collect_strings(&batches, "file_path"),
            vec![
                "data/eq_del_a.parquet",
                "data/p_a_1.parquet",
                "data/p_a_1.parquet",
                "data/p_a_2.parquet",
                "data/p_b_1.parquet",
                "data/pos_del_a.parquet",
            ]
        );

        // 6. entries (current: includes Existing, Deleted, Added across data + delete manifests)
        let batches = query_relation(IcebergMetadataRelationType::Entries, vec![]).await?;
        let mut entry_pairs = vec![];
        for batch in &batches {
            let statuses = batch
                .column_by_name("status")
                .expect("status")
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("int32");
            let data_files = batch
                .column_by_name("data_file")
                .expect("data_file")
                .as_any()
                .downcast_ref::<StructArray>()
                .expect("struct");
            let paths = data_files
                .column_by_name("file_path")
                .expect("file_path")
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8");
            for i in 0..batch.num_rows() {
                entry_pairs.push((statuses.value(i), paths.value(i).to_string()));
            }
        }
        entry_pairs.sort();
        assert_eq!(
            entry_pairs,
            vec![
                (0, "data/p_a_1.parquet".to_string()),
                (1, "data/eq_del_a.parquet".to_string()),
                (1, "data/p_a_2.parquet".to_string()),
                (1, "data/pos_del_a.parquet".to_string()),
                (2, "data/p_b_1.parquet".to_string()),
            ]
        );

        // 7. all_entries (m1 has 2, m2 has 3, d2 has 2 => 7 entries)
        let batches = query_relation(IcebergMetadataRelationType::AllEntries, vec![]).await?;
        let total_all_entries: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_all_entries, 7);

        // 8. all_manifests (snap10 -> m1, snap20 -> m2, d2)
        let batches = query_relation(IcebergMetadataRelationType::AllManifests, vec![]).await?;
        let mut manifest_refs = vec![];
        for batch in &batches {
            let paths = batch
                .column_by_name("path")
                .expect("path")
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8");
            let ref_snaps = batch
                .column_by_name("reference_snapshot_id")
                .expect("reference_snapshot_id")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64");
            for i in 0..batch.num_rows() {
                manifest_refs.push((ref_snaps.value(i), paths.value(i).to_string()));
            }
        }
        manifest_refs.sort();
        assert_eq!(
            manifest_refs,
            vec![
                (10, "metadata/m1.avro".to_string()),
                (20, "metadata/d2.avro".to_string()),
                (20, "metadata/m2.avro".to_string()),
            ]
        );

        // 9. partitions (current: only partition "a" is live)
        let batches = query_relation(IcebergMetadataRelationType::Partitions, vec![]).await?;
        assert_eq!(batches.len(), 1);
        let part_batch = &batches[0];
        assert_eq!(part_batch.num_rows(), 1);
        let part_struct = part_batch
            .column_by_name("partition")
            .expect("partition")
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("struct");
        let part_p = part_struct
            .column_by_name("p")
            .expect("p")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("utf8");
        assert_eq!(part_p.value(0), "a");
        assert_eq!(
            part_batch
                .column_by_name("record_count")
                .expect("record_count")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i64")
                .value(0),
            40
        );
        assert_eq!(
            part_batch
                .column_by_name("file_count")
                .expect("file_count")
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("i32")
                .value(0),
            2
        );
        assert_eq!(
            part_batch
                .column_by_name("total_data_file_size_in_bytes")
                .expect("total_data_file_size_in_bytes")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i64")
                .value(0),
            400
        );
        assert_eq!(
            part_batch
                .column_by_name("position_delete_record_count")
                .expect("position_delete_record_count")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i64")
                .value(0),
            2
        );
        assert_eq!(
            part_batch
                .column_by_name("position_delete_file_count")
                .expect("position_delete_file_count")
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("i32")
                .value(0),
            1
        );
        assert_eq!(
            part_batch
                .column_by_name("equality_delete_record_count")
                .expect("equality_delete_record_count")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i64")
                .value(0),
            1
        );
        assert_eq!(
            part_batch
                .column_by_name("equality_delete_file_count")
                .expect("equality_delete_file_count")
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("i32")
                .value(0),
            1
        );
        assert_eq!(
            part_batch
                .column_by_name("last_updated_at")
                .expect("last_updated_at")
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .expect("ts")
                .value(0),
            2_000_000
        );
        assert_eq!(
            part_batch
                .column_by_name("last_updated_snapshot_id")
                .expect("last_updated_snapshot_id")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i64")
                .value(0),
            20
        );

        // 10. position_deletes (Parquet position delete file)
        let batches = query_relation(IcebergMetadataRelationType::PositionDeletes, vec![]).await?;
        assert_eq!(batches.len(), 2);
        let mut pos_rows = vec![];
        for batch in &batches {
            let fp = batch
                .column_by_name("file_path")
                .expect("file_path")
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8");
            let pos = batch
                .column_by_name("pos")
                .expect("pos")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i64");
            let dfp = batch
                .column_by_name("delete_file_path")
                .expect("delete_file_path")
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8");
            let spec_ids = batch
                .column_by_name("spec_id")
                .expect("spec_id")
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("i32");
            for i in 0..batch.num_rows() {
                pos_rows.push((
                    fp.value(i).to_string(),
                    pos.value(i),
                    spec_ids.value(i),
                    dfp.value(i).to_string(),
                ));
            }
        }
        assert_eq!(
            pos_rows,
            vec![
                (
                    "data/p_a_1.parquet".to_string(),
                    0,
                    0,
                    "data/pos_del_a.parquet".to_string()
                ),
                (
                    "data/p_a_1.parquet".to_string(),
                    3,
                    0,
                    "data/pos_del_a.parquet".to_string()
                ),
            ]
        );

        // 11. Time Travel: VERSION AS OF 10 (snapshot ID)
        let v10 = vec![("versionAsOf".to_string(), "10".to_string())];
        let batches = query_relation(IcebergMetadataRelationType::Files, v10.clone()).await?;
        assert_eq!(
            collect_strings(&batches, "file_path"),
            vec!["data/p_a_1.parquet", "data/p_b_1.parquet"]
        );
        let batches = query_relation(IcebergMetadataRelationType::DeleteFiles, v10.clone()).await?;
        assert!(collect_strings(&batches, "file_path").is_empty());
        let batches = query_relation(IcebergMetadataRelationType::Manifests, v10.clone()).await?;
        assert_eq!(collect_strings(&batches, "path"), vec!["metadata/m1.avro"]);
        let batches = query_relation(IcebergMetadataRelationType::Partitions, v10.clone()).await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        let batches =
            query_relation(IcebergMetadataRelationType::PositionDeletes, v10.clone()).await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);

        // 12. Time Travel: VERSION AS OF 'v1' (tag ref)
        let tag_v1 = vec![("versionAsOf".to_string(), "v1".to_string())];
        let batches = query_relation(IcebergMetadataRelationType::DataFiles, tag_v1).await?;
        assert_eq!(
            collect_strings(&batches, "file_path"),
            vec!["data/p_a_1.parquet", "data/p_b_1.parquet"]
        );

        // 13. Time Travel: TIMESTAMP AS OF '1970-01-01T00:00:01.500Z' (resolves snap 10)
        let ts = vec![(
            "timestampAsOf".to_string(),
            "1970-01-01T00:00:01.500Z".to_string(),
        )];
        let batches = query_relation(IcebergMetadataRelationType::Files, ts.clone()).await?;
        assert_eq!(
            collect_strings(&batches, "file_path"),
            vec!["data/p_a_1.parquet", "data/p_b_1.parquet"]
        );
        let batches = query_relation(IcebergMetadataRelationType::Entries, ts).await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);

        // 14. Time travel rejected on non-time-travel metadata tables
        assert!(
            query_relation(IcebergMetadataRelationType::AllFiles, v10.clone())
                .await
                .is_err()
        );
        assert!(
            query_relation(IcebergMetadataRelationType::AllManifests, v10.clone())
                .await
                .is_err()
        );
        assert!(
            query_relation(IcebergMetadataRelationType::Snapshots, v10)
                .await
                .is_err()
        );

        // 15. Invalid snapshot ID and too-early timestamp return errors
        assert!(
            query_relation(
                IcebergMetadataRelationType::Files,
                vec![("versionAsOf".to_string(), "999".to_string())]
            )
            .await
            .is_err()
        );
        assert!(
            query_relation(
                IcebergMetadataRelationType::Files,
                vec![(
                    "timestampAsOf".to_string(),
                    "1970-01-01T00:00:00.500Z".to_string()
                )]
            )
            .await
            .is_err()
        );

        // 16. Puffin Deletion Vector in position_deletes (v3)
        let mut bitmap = roaring::RoaringTreemap::new();
        bitmap.insert(2);
        bitmap.insert(5);
        let dv_base_url = Url::parse("memory://bucket/partitioned/").expect("dv base URL");
        let dv_files = crate::io::deletion_vector::write_deletion_vectors(
            &storage,
            &dv_base_url.clone().into(),
            vec![crate::io::deletion_vector::DeletionVector {
                referenced_data_file: "data/p_a_2.parquet".to_string(),
                positions: bitmap,
                partition: vec![Some(Literal::Primitive(PrimitiveLiteral::String(
                    "a".to_string(),
                )))],
                partition_spec_id: 0,
            }],
            crate::io::deletion_vector::TARGET_PUFFIN_SIZE,
        )
        .await?;
        assert_eq!(dv_files.len(), 1);
        assert_eq!(dv_files[0].file_format, DataFileFormat::Puffin);

        let mut dv_manifest = ManifestWriter::new(
            Some(30),
            None,
            ManifestMetadata::new(
                Arc::new(schema),
                0,
                spec,
                FormatVersion::V3,
                ManifestContentType::Deletes,
            ),
        );
        dv_manifest.add_entry(ManifestEntry::new(
            ManifestStatus::Added,
            Some(30),
            Some(3),
            Some(3),
            dv_files[0].clone(),
        ));
        let dv_m_desc = dv_manifest
            .clone()
            .into_manifest_file("metadata/dv3.avro".into(), 3, 30)
            .expect("dv desc");
        storage
            .prefixed
            .put(
                &Path::from("metadata/dv3.avro"),
                Bytes::from(dv_manifest.finish().to_avro_bytes_v2().expect("dv bytes")).into(),
            )
            .await?;
        let mut list30 = ManifestListWriter::new();
        list30.append(dv_m_desc);
        storage
            .prefixed
            .put(
                &Path::from("metadata/snap30.avro"),
                Bytes::from(list30.to_bytes(FormatVersion::V2).expect("list30")).into(),
            )
            .await?;

        metadata.format_version = FormatVersion::V3;
        metadata.current_snapshot_id = Some(30);
        metadata.refs.get_mut("main").expect("main").snapshot_id = 30;
        metadata.snapshots.push(
            Snapshot::builder()
                .with_snapshot_id(30)
                .with_parent_snapshot_id(20)
                .with_sequence_number(3)
                .with_timestamp_ms(3_000)
                .with_manifest_list("metadata/snap30.avro".to_string())
                .with_schema_id(0)
                .with_summary(Summary::new(Operation::Delete))
                .build()
                .expect("snap30"),
        );
        let v3_meta_loc = format!("{url}/metadata/v3.metadata.json");
        storage
            .prefixed
            .put(
                &Path::from("metadata/v3.metadata.json"),
                Bytes::from(metadata.to_json().expect("v3 meta")).into(),
            )
            .await?;

        let dv_provider = metadata_relation_provider(
            &ctx.state(),
            url,
            Some(v3_meta_loc),
            IcebergMetadataRelationType::PositionDeletes,
            &IcebergReadOptions::resolve_option_layers(vec![]).expect("opts"),
        )
        .await?;
        let dv_plan = dv_provider.scan(&ctx.state(), None, &[], None).await?;
        let mut dv_positions = vec![];
        for p in 0..dv_plan.properties().partitioning.partition_count() {
            let part_batches: Vec<RecordBatch> =
                dv_plan.execute(p, ctx.task_ctx())?.try_collect().await?;
            for batch in part_batches {
                assert_eq!(batch.num_rows(), 1);
                let fp = batch
                    .column_by_name("file_path")
                    .expect("file_path")
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("utf8");
                let pos = batch
                    .column_by_name("pos")
                    .expect("pos")
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("i64");
                for i in 0..batch.num_rows() {
                    dv_positions.push((fp.value(i).to_string(), pos.value(i)));
                }
            }
        }
        assert_eq!(
            dv_positions,
            vec![
                ("data/p_a_2.parquet".to_string(), 2),
                ("data/p_a_2.parquet".to_string(), 5),
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn unpartitioned_partitions_table_omits_partition_and_spec_id_columns() -> Result<()> {
        use std::sync::Arc;

        use bytes::Bytes;
        use datafusion::arrow::array::{Int32Array, RecordBatch};
        use datafusion::prelude::SessionContext;
        use futures::TryStreamExt;
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::path::Path;
        use url::Url;

        use super::metadata_relation_provider;
        use crate::io::StoreContext;
        use crate::options::r#gen::IcebergReadOptions;
        use crate::spec::manifest_list::ManifestListWriter;
        use crate::spec::{
            DataFile, ManifestEntry, ManifestMetadata, ManifestStatus, ManifestWriter,
        };

        let url = Url::parse("memory://bucket/unpart").expect("URL");
        let store = Arc::new(InMemory::new());
        let storage = StoreContext::new(store.clone(), &url)?;
        let mut metadata = table_metadata();
        metadata.location = url.to_string();
        metadata.snapshots = vec![snapshot(10, None, 1, 1_000)];
        metadata.snapshots[0].manifest_list = "metadata/s10.avro".to_string();
        metadata.current_snapshot_id = Some(10);
        metadata.refs.clear();

        let mut writer = ManifestWriter::new(
            Some(10),
            None,
            ManifestMetadata::new(
                Arc::new(metadata.schemas[0].clone()),
                7,
                PartitionSpec::unpartitioned_spec(),
                FormatVersion::V2,
                ManifestContentType::Data,
            ),
        );
        for (idx, (records, size)) in [(5u64, 50u64), (7u64, 70u64)].into_iter().enumerate() {
            let file: DataFile = serde_json::from_value(serde_json::json!({
                "content": "DATA",
                "file_path": format!("data/f{idx}.parquet"),
                "file_format": "PARQUET",
                "partition": [],
                "record_count": records,
                "file_size_in_bytes": size,
                "partition_spec_id": 0
            }))
            .expect("file");
            writer.add_entry(ManifestEntry::new(
                ManifestStatus::Added,
                Some(10),
                Some(1),
                Some(1),
                file,
            ));
        }
        let desc = writer
            .clone()
            .into_manifest_file("metadata/m0.avro".into(), 1, 10)
            .expect("desc");
        storage
            .prefixed
            .put(
                &Path::from("metadata/m0.avro"),
                Bytes::from(writer.finish().to_avro_bytes_v2().expect("bytes")).into(),
            )
            .await?;
        let mut list = ManifestListWriter::new();
        list.append(desc);
        storage
            .prefixed
            .put(
                &Path::from("metadata/s10.avro"),
                Bytes::from(list.to_bytes(FormatVersion::V2).expect("list")).into(),
            )
            .await?;
        let meta_loc = format!("{url}/metadata/v1.metadata.json");
        storage
            .prefixed
            .put(
                &Path::from("metadata/v1.metadata.json"),
                Bytes::from(metadata.to_json().expect("json")).into(),
            )
            .await?;

        let ctx = SessionContext::new();
        ctx.register_object_store(&url, store);
        let provider = metadata_relation_provider(
            &ctx.state(),
            url,
            Some(meta_loc),
            IcebergMetadataRelationType::Partitions,
            &IcebergReadOptions::resolve_option_layers(vec![]).expect("opts"),
        )
        .await?;
        let schema = provider.schema();
        assert!(schema.column_with_name("partition").is_none());
        assert!(schema.column_with_name("spec_id").is_none());
        let plan = provider.scan(&ctx.state(), None, &[], None).await?;
        let batches: Vec<RecordBatch> = plan.execute(0, ctx.task_ctx())?.try_collect().await?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(
            batches[0]
                .column_by_name("record_count")
                .expect("record_count")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i64")
                .value(0),
            12
        );
        assert_eq!(
            batches[0]
                .column_by_name("file_count")
                .expect("file_count")
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("i32")
                .value(0),
            2
        );
        assert_eq!(
            batches[0]
                .column_by_name("total_data_file_size_in_bytes")
                .expect("size")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i64")
                .value(0),
            120
        );
        Ok(())
    }

    #[tokio::test]
    async fn all_manifests_streams_projected_batches_and_stops_at_limit() -> Result<()> {
        use std::sync::Arc;

        use bytes::Bytes;
        use datafusion::arrow::array::RecordBatch;
        use datafusion::prelude::{SessionConfig, SessionContext};
        use futures::TryStreamExt;
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::path::Path;
        use url::Url;

        use super::metadata_relation_provider;
        use crate::io::StoreContext;
        use crate::options::r#gen::IcebergReadOptions;
        use crate::spec::ManifestFile;
        use crate::spec::manifest_list::ManifestListWriter;

        let url = Url::parse("memory://bucket/all-manifests-stream").expect("URL");
        let store = Arc::new(InMemory::new());
        let storage = StoreContext::new(store.clone(), &url)?;
        let mut metadata = table_metadata();
        metadata.location = url.to_string();
        metadata.snapshots = vec![
            snapshot(10, None, 1, 1_000),
            snapshot(20, Some(10), 2, 2_000),
        ];
        metadata.snapshots[0].manifest_list = "metadata/s10.avro".to_string();
        // Deliberately missing: a streaming scan that stops at limit <= 2 must never read it.
        metadata.snapshots[1].manifest_list = "metadata/missing-s20.avro".to_string();
        metadata.current_snapshot_id = Some(20);
        metadata.refs.clear();

        let mut list = ManifestListWriter::new();
        for idx in 0..2 {
            list.append(ManifestFile {
                manifest_path: format!("metadata/m{idx}.avro"),
                manifest_length: 128 + idx,
                partition_spec_id: 0,
                content: ManifestContentType::Data,
                sequence_number: 1,
                min_sequence_number: 1,
                added_snapshot_id: 10,
                added_files_count: Some(1),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                added_rows_count: Some(10),
                existing_rows_count: Some(0),
                deleted_rows_count: Some(0),
                partitions: Some(vec![]),
                key_metadata: None,
                first_row_id: None,
            });
        }
        storage
            .prefixed
            .put(
                &Path::from("metadata/s10.avro"),
                Bytes::from(list.to_bytes(FormatVersion::V2).expect("list")).into(),
            )
            .await?;
        let meta_loc = format!("{url}/metadata/v1.metadata.json");
        storage
            .prefixed
            .put(
                &Path::from("metadata/v1.metadata.json"),
                Bytes::from(metadata.to_json().expect("json")).into(),
            )
            .await?;

        let ctx = SessionContext::new_with_config(SessionConfig::new().with_batch_size(1));
        ctx.register_object_store(&url, store);
        let provider = metadata_relation_provider(
            &ctx.state(),
            url,
            Some(meta_loc),
            IcebergMetadataRelationType::AllManifests,
            &IcebergReadOptions::resolve_option_layers(vec![]).expect("opts"),
        )
        .await?;

        let schema = provider.schema();
        let path_idx = schema.index_of("path")?;
        let ref_snap_idx = schema.index_of("reference_snapshot_id")?;
        let projection = [path_idx, ref_snap_idx];

        let plan = provider
            .scan(&ctx.state(), Some(&projection), &[], Some(2))
            .await?;
        let batches: Vec<RecordBatch> = plan.execute(0, ctx.task_ctx())?.try_collect().await?;
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].num_columns(), 2);
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(batches[1].num_rows(), 1);
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8")
                .value(0),
            "metadata/m0.avro"
        );
        assert_eq!(
            batches[1]
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8")
                .value(0),
            "metadata/m1.avro"
        );
        assert_eq!(
            batches[0]
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i64")
                .value(0),
            10
        );

        let empty_proj_plan = provider.scan(&ctx.state(), Some(&[]), &[], Some(1)).await?;
        let empty_proj_batches: Vec<RecordBatch> = empty_proj_plan
            .execute(0, ctx.task_ctx())?
            .try_collect()
            .await?;
        assert_eq!(empty_proj_batches.len(), 1);
        assert_eq!(empty_proj_batches[0].num_columns(), 0);
        assert_eq!(empty_proj_batches[0].num_rows(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn position_deletes_resolves_parquet_columns_by_reserved_field_id() -> Result<()> {
        use std::sync::Arc;

        use bytes::Bytes;
        use datafusion::arrow::array::{Int32Array, RecordBatch, StructArray};
        use datafusion::arrow::datatypes::{Field, Fields, Schema as ArrowSchema};
        use datafusion::prelude::SessionContext;
        use futures::TryStreamExt;
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::path::Path;
        use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
        use url::Url;

        use super::metadata_relation_provider;
        use crate::io::StoreContext;
        use crate::options::r#gen::IcebergReadOptions;
        use crate::spec::manifest_list::ManifestListWriter;
        use crate::spec::{
            DataFile, ManifestEntry, ManifestMetadata, ManifestStatus, ManifestWriter, NestedField,
            PrimitiveType, Type,
        };

        let url = Url::parse("memory://bucket/pos-delete-field-ids").expect("URL");
        let store = Arc::new(InMemory::new());
        let storage = StoreContext::new(store.clone(), &url)?;

        let table_schema = Schema::builder()
            .with_schema_id(7)
            .with_fields(vec![
                Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "name",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .expect("schema");

        let mut metadata = table_metadata();
        metadata.location = url.to_string();
        metadata.schemas = vec![table_schema.clone()];
        metadata.last_column_id = 2;
        metadata.snapshots = vec![snapshot(10, None, 1, 1_000)];
        metadata.snapshots[0].manifest_list = "metadata/s10.avro".to_string();
        metadata.current_snapshot_id = Some(10);
        metadata.refs.clear();

        let row_child_fields: Fields = vec![
            Arc::new(
                Field::new("col_id", DataType::Int32, false)
                    .with_metadata([(PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string())]),
            ),
            Arc::new(
                Field::new("col_name", DataType::Utf8, true)
                    .with_metadata([(PARQUET_FIELD_ID_META_KEY.to_string(), "2".to_string())]),
            ),
        ]
        .into();
        let row_array = StructArray::try_new(
            row_child_fields.clone(),
            vec![
                Arc::new(Int32Array::from(vec![101, 102])),
                Arc::new(StringArray::from(vec![Some("alice"), Some("bob")])),
            ],
            None,
        )?;
        let delete_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("fp", DataType::Utf8, false).with_metadata([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "2147483546".to_string(),
            )]),
            Field::new("p", DataType::Int64, false).with_metadata([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "2147483545".to_string(),
            )]),
            Field::new("deleted_row", DataType::Struct(row_child_fields), true).with_metadata([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "2147483544".to_string(),
            )]),
        ]));
        let delete_batch = RecordBatch::try_new(
            delete_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![
                    "data/f0.parquet",
                    "data/f0.parquet",
                ])),
                Arc::new(Int64Array::from(vec![3i64, 7i64])),
                Arc::new(row_array),
            ],
        )?;
        let mut parquet_buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut parquet_buf, delete_schema, None)?;
            writer.write(&delete_batch)?;
            writer.close()?;
        }
        let parquet_len = parquet_buf.len() as u64;
        storage
            .prefixed
            .put(
                &Path::from("data/del0.parquet"),
                Bytes::from(parquet_buf).into(),
            )
            .await?;

        let mut writer = ManifestWriter::new(
            Some(10),
            None,
            ManifestMetadata::new(
                Arc::new(table_schema),
                7,
                PartitionSpec::unpartitioned_spec(),
                FormatVersion::V2,
                ManifestContentType::Deletes,
            ),
        );
        let delete_file: DataFile = serde_json::from_value(serde_json::json!({
            "content": "POSITIONDELETES",
            "file_path": "data/del0.parquet",
            "file_format": "PARQUET",
            "partition": [],
            "record_count": 2,
            "file_size_in_bytes": parquet_len,
            "partition_spec_id": 0
        }))
        .expect("delete file");
        writer.add_entry(ManifestEntry::new(
            ManifestStatus::Added,
            Some(10),
            Some(1),
            Some(1),
            delete_file,
        ));
        let desc = writer
            .clone()
            .into_manifest_file("metadata/del-m0.avro".into(), 1, 10)
            .expect("desc");
        storage
            .prefixed
            .put(
                &Path::from("metadata/del-m0.avro"),
                Bytes::from(writer.finish().to_avro_bytes_v2().expect("bytes")).into(),
            )
            .await?;
        let mut list = ManifestListWriter::new();
        list.append(desc);
        storage
            .prefixed
            .put(
                &Path::from("metadata/s10.avro"),
                Bytes::from(list.to_bytes(FormatVersion::V2).expect("list")).into(),
            )
            .await?;
        let meta_loc = format!("{url}/metadata/v1.metadata.json");
        storage
            .prefixed
            .put(
                &Path::from("metadata/v1.metadata.json"),
                Bytes::from(metadata.to_json().expect("json")).into(),
            )
            .await?;

        let ctx = SessionContext::new();
        ctx.register_object_store(&url, store);
        let provider = metadata_relation_provider(
            &ctx.state(),
            url,
            Some(meta_loc),
            IcebergMetadataRelationType::PositionDeletes,
            &IcebergReadOptions::resolve_option_layers(vec![]).expect("opts"),
        )
        .await?;
        let plan = provider.scan(&ctx.state(), None, &[], None).await?;
        let batches: Vec<RecordBatch> = plan.execute(0, ctx.task_ctx())?.try_collect().await?;
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 2);
        let file_paths = batch
            .column_by_name("file_path")
            .expect("file_path")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("utf8");
        assert_eq!(file_paths.value(0), "data/f0.parquet");
        assert_eq!(file_paths.value(1), "data/f0.parquet");
        let positions = batch
            .column_by_name("pos")
            .expect("pos")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64");
        assert_eq!(positions.value(0), 3);
        assert_eq!(positions.value(1), 7);
        let rows = batch
            .column_by_name("row")
            .expect("row")
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("struct");
        assert!(!rows.is_null(0));
        assert!(!rows.is_null(1));
        let ids = rows
            .column_by_name("id")
            .expect("id")
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("i32");
        assert_eq!(ids.value(0), 101);
        assert_eq!(ids.value(1), 102);
        let names = rows
            .column_by_name("name")
            .expect("name")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("utf8");
        assert_eq!(names.value(0), "alice");
        assert_eq!(names.value(1), "bob");
        Ok(())
    }
}
