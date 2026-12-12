// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use chrono::{SecondsFormat, TimeZone, Utc};
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::catalog::Session;
use datafusion::common::{Result, exec_err, plan_err};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use sail_common_datafusion::lakeprocedure::LakeProcedureInvocation;
use url::Url;

use super::{optional_i64, optional_timestamp_micros};
use crate::deletion_vector::resolve_dv_absolute_path;
use crate::delta_log::LogStoreRef;
use crate::snapshot::DeltaSnapshot;
use crate::spec::{
    Add, CLUSTERING_DOMAIN_NAME, ClusteringDomain, ColumnMappingMode, ColumnMetadataKey,
    CommitAction, DeltaError, DeltaOperation, DomainMetadata, LogicalFileKey, Metadata,
    MetadataValue, ROW_TRACKING_DOMAIN_NAME, StructField, StructType, TransactionError,
    logical_file_key,
};
use crate::table::{DeltaTable, find_version_for_timestamp};
use crate::transaction::{CommitBuilder, CommitProperties, PROTOCOL};

pub(super) async fn execute(
    session: &dyn Session,
    current_snapshot: Arc<DeltaSnapshot>,
    log_store: LogStoreRef,
    invocation: &LakeProcedureInvocation,
    options: &BTreeMap<String, String>,
) -> Result<RecordBatch> {
    let version = optional_i64(invocation, "version")?;
    let timestamp_micros = optional_timestamp_micros(invocation, "timestamp")?;

    let (target_version, operation) = match (version, timestamp_micros) {
        (Some(_), Some(_)) => {
            return plan_err!("RESTORE cannot specify both VERSION and TIMESTAMP");
        }
        (None, None) => {
            return plan_err!("RESTORE requires either VERSION AS OF or TIMESTAMP AS OF");
        }
        (Some(v), None) => {
            let latest = current_snapshot.version();
            if v < 0 {
                return plan_err!("Cannot restore table to negative version {v}");
            }
            if v > latest {
                return plan_err!(
                    "Cannot restore table to version {v}: latest version is {latest}"
                );
            }
            (
                v,
                DeltaOperation::Restore {
                    version: Some(v),
                    timestamp: None,
                },
            )
        }
        (None, Some(micros)) => {
            let datetime = Utc.timestamp_micros(micros).single().ok_or_else(|| {
                DeltaError::generic("RESTORE timestamp is out of range".to_string())
            })?;
            let timestamp_str = datetime.to_rfc3339_opts(SecondsFormat::AutoSi, true);
            let mut table = DeltaTable {
                state: Some(current_snapshot.clone()),
                config: current_snapshot.load_config().clone(),
                log_store: log_store.clone(),
            };
            let resolved_version = find_version_for_timestamp(&mut table, datetime)
                .await
                .map_err(|err| {
                    if matches!(err, DeltaError::MissingVersion) {
                        DeltaError::generic(format!(
                            "No version of the Delta table exists at or before timestamp {timestamp_str}"
                        ))
                    } else {
                        err
                    }
                })?;
            (
                resolved_version,
                DeltaOperation::Restore {
                    version: None,
                    timestamp: Some(timestamp_str),
                },
            )
        }
    };

    // Restoring to the current version is a no-op; return current table metrics without committing.
    if target_version == current_snapshot.version() {
        let table_size_after_restore = sum_sizes(current_snapshot.adds().iter())?;
        let num_of_files_after_restore = i64::try_from(current_snapshot.adds().len())
            .map_err(|_| DeltaError::generic("RESTORE file count overflow"))?;
        return build_metrics_batch(
            invocation,
            table_size_after_restore,
            num_of_files_after_restore,
            0,
            0,
            0,
            0,
        );
    }

    let target_snapshot = Arc::new(
        DeltaSnapshot::try_new(
            log_store.as_ref(),
            current_snapshot.load_config().clone(),
            Some(target_version),
            None,
        )
        .await
        .map_err(|err| {
            if matches!(err, DeltaError::MissingVersion) {
                DeltaError::generic(format!(
                    "Cannot restore table to version {target_version}: version is not available in the Delta log"
                ))
            } else {
                err
            }
        })?,
    );

    // [CREDIT]: https://github.com/delta-io/delta/blob/a81a187/spark/src/test/scala/org/apache/spark/sql/delta/RestoreTableSQLSuite.scala#L106-L139
    let current_cm_mode = current_snapshot.effective_column_mapping_mode();
    let target_cm_mode = target_snapshot.effective_column_mapping_mode();
    if current_cm_mode != ColumnMappingMode::None && target_cm_mode != current_cm_mode {
        return plan_err!(
            "Cannot restore table to version {target_version}: changing column mapping mode from '{}' to '{}' is not supported",
            current_cm_mode.as_ref(),
            target_cm_mode.as_ref()
        );
    }

    // Diff active logical files by (normalized path, deletion vector).
    let current_keys: HashSet<LogicalFileKey> = current_snapshot
        .adds()
        .iter()
        .map(|add| logical_file_key(&add.path, add.deletion_vector.as_ref()))
        .collect();
    let target_keys: HashSet<LogicalFileKey> = target_snapshot
        .adds()
        .iter()
        .map(|add| logical_file_key(&add.path, add.deletion_vector.as_ref()))
        .collect();

    let files_to_remove: Vec<&Add> = current_snapshot
        .adds()
        .iter()
        .filter(|add| {
            !target_keys.contains(&logical_file_key(&add.path, add.deletion_vector.as_ref()))
        })
        .collect();
    let files_to_add: Vec<&Add> = target_snapshot
        .adds()
        .iter()
        .filter(|add| {
            !current_keys.contains(&logical_file_key(&add.path, add.deletion_vector.as_ref()))
        })
        .collect();

    let ignore_missing_files = options
        .get("spark.sql.files.ignoreMissingFiles")
        .map(|value| value.to_ascii_lowercase().parse::<bool>())
        .transpose()
        .map_err(|e| DeltaError::generic(e.to_string()))?
        .unwrap_or(false);

    if !ignore_missing_files && !files_to_add.is_empty() {
        verify_restored_files_exist(
            log_store.root_object_store(None),
            current_snapshot.table_url(),
            target_version,
            &files_to_add,
            session.config().target_partitions().max(1),
        )
        .await?;
    }

    // Never downgrade protocol; keep the union/max of current and target protocol requirements.
    let merged_protocol = current_snapshot
        .protocol()
        .merge_upgrade_requirements(target_snapshot.protocol());
    PROTOCOL
        .can_write_to_protocol(&merged_protocol)
        .map_err(DeltaError::from)?;

    let mut actions = Vec::with_capacity(files_to_remove.len() + files_to_add.len() + 2);
    if &merged_protocol != current_snapshot.protocol() {
        actions.push(CommitAction::Protocol(merged_protocol.clone()));
    }

    // [CREDIT]: https://github.com/delta-io/delta/blob/a81a187/spark/src/main/scala/org/apache/spark/sql/delta/commands/RestoreTableCommand.scala#L217-L225
    let restored_metadata = merge_identity_high_water_marks(
        target_snapshot.metadata(),
        target_cm_mode,
        current_snapshot.metadata(),
        current_cm_mode,
    )?;
    if &restored_metadata != current_snapshot.metadata() {
        actions.push(CommitAction::Metadata(restored_metadata));
    }

    // [CREDIT]: https://github.com/delta-io/delta/blob/a81a187/spark/src/main/scala/org/apache/spark/sql/delta/DomainMetadataUtils.scala#L113-L145
    // Restore non-row-tracking domain metadata (e.g. liquid clustering) when supported.
    // Row tracking domain metadata is managed automatically by CommitBuilder.
    if merged_protocol.supports_domain_metadata() {
        let target_clustering = target_snapshot
            .domain_metadata()
            .get(CLUSTERING_DOMAIN_NAME)
            .filter(|dm| !dm.removed);
        let current_clustering = current_snapshot
            .domain_metadata()
            .get(CLUSTERING_DOMAIN_NAME)
            .filter(|dm| !dm.removed);
        match (target_clustering, current_clustering) {
            (Some(target_dm), current_dm) if current_dm != Some(target_dm) => {
                actions.push(CommitAction::DomainMetadata(target_dm.clone()));
            }
            (None, Some(current_dm)) => {
                let empty_dm = ClusteringDomain::empty().to_domain_metadata()?;
                if current_dm.configuration != empty_dm.configuration {
                    actions.push(CommitAction::DomainMetadata(empty_dm));
                }
            }
            _ => {}
        }

        for (domain, target_dm) in target_snapshot.domain_metadata() {
            if domain == ROW_TRACKING_DOMAIN_NAME || domain == CLUSTERING_DOMAIN_NAME {
                continue;
            }
            if current_snapshot.domain_metadata().get(domain) != Some(target_dm) {
                actions.push(CommitAction::DomainMetadata(target_dm.clone()));
            }
        }
        for domain in current_snapshot.domain_metadata().keys() {
            if domain == ROW_TRACKING_DOMAIN_NAME || domain == CLUSTERING_DOMAIN_NAME {
                continue;
            }
            if !target_snapshot.domain_metadata().contains_key(domain) {
                actions.push(CommitAction::DomainMetadata(DomainMetadata {
                    domain: domain.clone(),
                    configuration: String::new(),
                    removed: true,
                }));
            }
        }
    }

    let deletion_timestamp = Utc::now().timestamp_millis();
    for add in &files_to_remove {
        actions.push(CommitAction::Remove(
            (*add).clone().into_remove(deletion_timestamp),
        ));
    }
    for add in &files_to_add {
        let mut restored = (*add).clone();
        restored.data_change = true;
        actions.push(CommitAction::Add(restored));
    }

    let table_size_after_restore = sum_sizes(target_snapshot.adds().iter())?;
    let num_of_files_after_restore = i64::try_from(target_snapshot.adds().len())
        .map_err(|_| DeltaError::generic("RESTORE file count overflow"))?;
    let num_removed_files = i64::try_from(files_to_remove.len())
        .map_err(|_| DeltaError::generic("RESTORE removed file count overflow"))?;
    let num_restored_files = i64::try_from(files_to_add.len())
        .map_err(|_| DeltaError::generic("RESTORE restored file count overflow"))?;
    let removed_files_size = sum_sizes(files_to_remove.iter().copied())?;
    let restored_files_size = sum_sizes(files_to_add.iter().copied())?;

    let commit_metrics: HashMap<String, serde_json::Value> = [
        ("tableSizeAfterRestore", table_size_after_restore),
        ("numOfFilesAfterRestore", num_of_files_after_restore),
        ("numRemovedFiles", num_removed_files),
        ("numRestoredFiles", num_restored_files),
        ("removedFilesSize", removed_files_size),
        ("restoredFilesSize", restored_files_size),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), serde_json::Value::String(v.to_string())))
    .collect();

    let commit = CommitBuilder::from(
        CommitProperties::from_session_config(session.config())?
            .with_operation_metrics(commit_metrics),
    )
    // The file diff is valid only for the exact snapshot it was computed against.
    .with_max_retries(0)
    .with_actions(actions)
    .build(Some(current_snapshot), log_store, operation)
    .await;
    if matches!(
        commit,
        Err(DeltaError::Transaction(
            TransactionError::MaxCommitAttempts(_)
        ))
    ) {
        return exec_err!("Cannot RESTORE because the table changed concurrently");
    }
    commit?;

    build_metrics_batch(
        invocation,
        table_size_after_restore,
        num_of_files_after_restore,
        num_removed_files,
        num_restored_files,
        removed_files_size,
        restored_files_size,
    )
}

fn build_metrics_batch(
    invocation: &LakeProcedureInvocation,
    table_size_after_restore: i64,
    num_of_files_after_restore: i64,
    num_removed_files: i64,
    num_restored_files: i64,
    removed_files_size: i64,
    restored_files_size: i64,
) -> Result<RecordBatch> {
    let schema = invocation.procedure.schema();
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![table_size_after_restore])),
            Arc::new(Int64Array::from(vec![num_of_files_after_restore])),
            Arc::new(Int64Array::from(vec![num_removed_files])),
            Arc::new(Int64Array::from(vec![num_restored_files])),
            Arc::new(Int64Array::from(vec![removed_files_size])),
            Arc::new(Int64Array::from(vec![restored_files_size])),
        ],
    )?)
}

fn merge_identity_high_water_marks(
    target_metadata: &Metadata,
    target_cm_mode: ColumnMappingMode,
    current_metadata: &Metadata,
    current_cm_mode: ColumnMappingMode,
) -> Result<Metadata> {
    let current_schema = current_metadata.parse_schema()?;
    let mut current_hwms: HashMap<String, i64> = HashMap::new();
    for field in current_schema.fields() {
        if let Some(MetadataValue::Number(hwm)) = field
            .metadata()
            .get(ColumnMetadataKey::IdentityHighWaterMark.as_ref())
        {
            current_hwms.insert(field.physical_name(current_cm_mode).to_string(), *hwm);
        }
    }
    if current_hwms.is_empty() {
        return Ok(target_metadata.clone());
    }

    let target_schema = target_metadata.parse_schema()?;
    let mut changed = false;
    let mut updated_fields: Vec<StructField> = Vec::with_capacity(target_schema.fields().len());
    for field in target_schema.fields() {
        let mut updated = field.clone();
        let phys_name = field.physical_name(target_cm_mode);
        let step = match field
            .metadata()
            .get(ColumnMetadataKey::IdentityStep.as_ref())
        {
            Some(MetadataValue::Number(s)) => Some(*s),
            _ => None,
        };
        if let (Some(step), Some(&current_hwm)) = (step, current_hwms.get(phys_name)) {
            let existing_hwm = match field
                .metadata()
                .get(ColumnMetadataKey::IdentityHighWaterMark.as_ref())
            {
                Some(MetadataValue::Number(v)) => Some(*v),
                _ => None,
            };
            let merged_hwm = match existing_hwm {
                None => current_hwm,
                Some(prev) if step > 0 => prev.max(current_hwm),
                Some(prev) => prev.min(current_hwm),
            };
            if existing_hwm != Some(merged_hwm) {
                updated.metadata.insert(
                    ColumnMetadataKey::IdentityHighWaterMark
                        .as_ref()
                        .to_string(),
                    MetadataValue::Number(merged_hwm),
                );
                changed = true;
            }
        }
        updated_fields.push(updated);
    }

    if !changed {
        return Ok(target_metadata.clone());
    }

    let merged_schema = StructType::try_new(updated_fields)?;
    Ok(target_metadata.clone().with_schema(&merged_schema)?)
}

fn sum_sizes<'a>(mut adds: impl Iterator<Item = &'a Add>) -> Result<i64> {
    adds.try_fold(0_i64, |total, add| {
        total
            .checked_add(add.size)
            .ok_or_else(|| DeltaError::generic("RESTORE byte count overflow").into())
    })
}

async fn verify_restored_files_exist(
    store: Arc<dyn ObjectStore>,
    table_url: &Url,
    target_version: i64,
    files_to_add: &[&Add],
    concurrency: usize,
) -> Result<()> {
    let mut paths_to_check = HashMap::new();
    for add in files_to_add {
        // Shallow clones can reference files outside the table prefix.
        let url = crate::clone::data_file_url(table_url, &add.path)?;
        paths_to_check.insert(Path::from_url_path(url.path())?, add.path.clone());
        if let Some(dv) = add.deletion_vector.as_ref()
            && let Some(url) = resolve_dv_absolute_path(table_url, dv)?
        {
            if url.scheme() != table_url.scheme() || url.authority() != table_url.authority() {
                return plan_err!("RESTORE cannot verify deletion vectors across object stores");
            }
            paths_to_check.insert(Path::from_url_path(url.path())?, url.to_string());
        }
    }

    let checks = paths_to_check.into_iter().map(|(path, display)| {
        let store = store.clone();
        async move {
            match store.head(&path).await {
                Ok(_) => Ok(()),
                Err(object_store::Error::NotFound { .. }) => exec_err!(
                    "Cannot restore table to version {target_version}: file '{display}' is missing and may have been deleted by VACUUM"
                ),
                Err(err) => Err(err.into()),
            }
        }
    });

    stream::iter(checks)
        .buffer_unordered(concurrency)
        .try_collect::<Vec<()>>()
        .await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Arc;

    use bytes::Bytes;
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::Int64Type;
    use datafusion::prelude::SessionContext;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStoreExt, PutPayload};
    use sail_common_datafusion::lakeprocedure::{LakeProcedureInvocation, LakeProcedureValue};
    use url::Url;

    use super::*;
    use crate::delta_log::{LogStoreRef, StorageConfig, default_logstore};
    use crate::snapshot::{DeltaSnapshot, DeltaSnapshotConfig};
    use crate::spec::inspection::DeltaCommandType;
    use crate::spec::{
        Add, CommitAction, DataType, DeletionVectorDescriptor, DeltaOperation, Metadata, Protocol,
        SaveMode, StorageType, StructField, StructType, TableFeature,
    };
    use crate::transaction::CommitBuilder;

    fn make_invocation(
        version: Option<i64>,
        timestamp_micros: Option<i64>,
    ) -> LakeProcedureInvocation {
        let procedure = super::super::descriptor(DeltaCommandType::Restore);
        let mut arguments = vec![LakeProcedureValue::Null; procedure.parameters.len()];
        arguments[0] = LakeProcedureValue::Utf8("test_table".to_string());
        if let Some(v) = version {
            arguments[1] = LakeProcedureValue::Int64(v);
        }
        if let Some(ts) = timestamp_micros {
            arguments[2] = LakeProcedureValue::TimestampMicros(ts);
        }
        LakeProcedureInvocation {
            arguments,
            procedure,
        }
    }

    fn extract_metrics(batch: &RecordBatch) -> (i64, i64, i64, i64, i64, i64) {
        assert_eq!(batch.num_rows(), 1);
        let col = |idx: usize| batch.column(idx).as_primitive::<Int64Type>().value(0);
        (col(0), col(1), col(2), col(3), col(4), col(5))
    }

    async fn put_file(store: &Arc<InMemory>, name: &str, size: usize) -> Result<Add> {
        let data = vec![b'x'; size];
        store
            .put(&Path::from(name), PutPayload::from_bytes(Bytes::from(data)))
            .await?;
        Ok(Add {
            path: name.to_string(),
            partition_values: HashMap::new(),
            size: size as i64,
            modification_time: 1_700_000_000_000,
            data_change: true,
            stats: Some(r#"{"numRecords":1}"#.to_string()),
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
            commit_version: None,
            commit_timestamp: None,
        })
    }

    async fn setup_table(
        store: Arc<InMemory>,
        name: &str,
    ) -> Result<(LogStoreRef, Metadata, Protocol)> {
        let url = Url::parse(&format!("memory://{name}/"))
            .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
        let log_store = default_logstore(store.clone(), store, &url, &StorageConfig);
        let protocol = Protocol::new(1, 2, None, None);
        let metadata = Metadata::try_new(
            Some(name.to_string()),
            Some("initial".to_string()),
            StructType::try_new([StructField::not_null("id", DataType::LONG)])?,
            vec![],
            0,
            HashMap::new(),
        )?;
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: url.to_string(),
                    protocol: Box::new(protocol.clone()),
                    metadata: Box::new(metadata.clone()),
                },
            )
            .await?;
        Ok((log_store, metadata, protocol))
    }

    async fn load_latest(log_store: &LogStoreRef) -> Result<Arc<DeltaSnapshot>> {
        Ok(Arc::new(
            DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                None,
                None,
            )
            .await?,
        ))
    }

    #[tokio::test]
    async fn restore_to_version_and_restore_after_restore() -> Result<()> {
        let session = SessionContext::new().state();
        let store = Arc::new(InMemory::new());
        let (log_store, _, _) = setup_table(store.clone(), "restore_basic").await?;

        // v1: add f1 (100 bytes)
        let f1 = put_file(&store, "f1.parquet", 100).await?;
        let s0 = load_latest(&log_store).await?;
        CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(f1.clone())])
            .build(
                Some(s0),
                log_store.clone(),
                DeltaOperation::Write {
                    mode: SaveMode::Append,
                    partition_by: None,
                    predicate: None,
                    overwrite_scope: None,
                },
            )
            .await?;

        // v2: remove f1, add f2 (250 bytes) and f3 (150 bytes)
        let f2 = put_file(&store, "f2.parquet", 250).await?;
        let f3 = put_file(&store, "f3.parquet", 150).await?;
        let s1 = load_latest(&log_store).await?;
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Remove(f1.clone().into_remove(1_700_000_001_000)),
                CommitAction::Add(f2.clone()),
                CommitAction::Add(f3.clone()),
            ])
            .build(
                Some(s1),
                log_store.clone(),
                DeltaOperation::Write {
                    mode: SaveMode::Overwrite,
                    partition_by: None,
                    predicate: None,
                    overwrite_scope: None,
                },
            )
            .await?;

        // v3: RESTORE TO VERSION AS OF 1
        let s2 = load_latest(&log_store).await?;
        let batch = execute(
            &session,
            s2,
            log_store.clone(),
            &make_invocation(Some(1), None),
            &BTreeMap::new(),
        )
        .await?;
        assert_eq!(extract_metrics(&batch), (100, 1, 2, 1, 400, 100));

        let s3 = load_latest(&log_store).await?;
        assert_eq!(s3.version(), 3);
        assert_eq!(s3.adds().len(), 1);
        assert_eq!(s3.adds()[0].path, "f1.parquet");

        // v4: RESTORE TO VERSION AS OF 2 (restore after restore)
        let batch = execute(
            &session,
            s3,
            log_store.clone(),
            &make_invocation(Some(2), None),
            &BTreeMap::new(),
        )
        .await?;
        assert_eq!(extract_metrics(&batch), (400, 2, 1, 2, 100, 400));

        let s4 = load_latest(&log_store).await?;
        assert_eq!(s4.version(), 4);
        assert_eq!(s4.adds().len(), 2);

        // RESTORE TO CURRENT VERSION (4) -> true no-op (no new commit)
        let batch = execute(
            &session,
            s4,
            log_store.clone(),
            &make_invocation(Some(4), None),
            &BTreeMap::new(),
        )
        .await?;
        assert_eq!(extract_metrics(&batch), (400, 2, 0, 0, 0, 0));

        let s5 = load_latest(&log_store).await?;
        assert_eq!(s5.version(), 4);
        assert_eq!(s5.adds().len(), 2);

        Ok(())
    }

    #[tokio::test]
    async fn restore_rejects_concurrent_blind_append() -> Result<()> {
        let session = SessionContext::new().state();
        let store = Arc::new(InMemory::new());
        let (log_store, metadata, _) = setup_table(store.clone(), "restore_conflict").await?;
        let properties = HashMap::from([(
            "delta.isolationLevel".to_string(),
            "WriteSerializable".to_string(),
        )]);
        CommitBuilder::default()
            .with_actions(vec![CommitAction::Metadata(
                metadata.with_configuration(properties.clone()),
            )])
            .build(
                Some(load_latest(&log_store).await?),
                log_store.clone(),
                DeltaOperation::SetTableProperties { properties },
            )
            .await?;

        let append = |snapshot, add| {
            CommitBuilder::default()
                .with_actions(vec![CommitAction::Add(add)])
                .build(
                    Some(snapshot),
                    log_store.clone(),
                    DeltaOperation::Write {
                        mode: SaveMode::Append,
                        partition_by: None,
                        predicate: None,
                        overwrite_scope: None,
                    },
                )
        };
        append(
            load_latest(&log_store).await?,
            put_file(&store, "first.parquet", 100).await?,
        )
        .await?;
        let read_snapshot = load_latest(&log_store).await?;
        append(
            read_snapshot.clone(),
            put_file(&store, "concurrent.parquet", 100).await?,
        )
        .await?;

        let result = execute(
            &session,
            read_snapshot,
            log_store.clone(),
            &make_invocation(Some(1), None),
            &BTreeMap::new(),
        )
        .await;
        assert!(
            matches!(result, Err(datafusion_common::DataFusionError::Execution(message)) if message.contains("changed concurrently"))
        );
        let latest = load_latest(&log_store).await?;
        assert_eq!(latest.version(), 3);
        assert_eq!(latest.adds().len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn restore_metadata_preserves_upgraded_protocol() -> Result<()> {
        let session = SessionContext::new().state();
        let store = Arc::new(InMemory::new());
        let (log_store, metadata_v0, _) = setup_table(store.clone(), "restore_meta").await?;

        // v1: upgrade protocol and evolve schema + table properties
        let upgraded_protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::DeletionVectors]),
            Some(vec![TableFeature::DeletionVectors]),
        );
        let evolved_metadata = Metadata::try_new(
            Some("restore_meta".to_string()),
            Some("updated".to_string()),
            StructType::try_new([
                StructField::not_null("id", DataType::LONG),
                StructField::nullable("extra", DataType::STRING),
            ])?,
            vec![],
            0,
            HashMap::from([(
                "delta.enableDeletionVectors".to_string(),
                "true".to_string(),
            )]),
        )?;
        let s0 = load_latest(&log_store).await?;
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(upgraded_protocol.clone()),
                CommitAction::Metadata(evolved_metadata.clone()),
            ])
            .build(
                Some(s0),
                log_store.clone(),
                DeltaOperation::SetTableProperties {
                    properties: HashMap::from([(
                        "delta.enableDeletionVectors".to_string(),
                        "true".to_string(),
                    )]),
                },
            )
            .await?;

        // v2: RESTORE TO VERSION AS OF 0 -> restores metadata_v0 but keeps upgraded_protocol!
        let s1 = load_latest(&log_store).await?;
        execute(
            &session,
            s1,
            log_store.clone(),
            &make_invocation(Some(0), None),
            &BTreeMap::new(),
        )
        .await?;

        let s2 = load_latest(&log_store).await?;
        assert_eq!(s2.version(), 2);
        assert_eq!(s2.metadata(), &metadata_v0);
        assert_eq!(s2.protocol().min_reader_version(), 3);
        assert_eq!(s2.protocol().min_writer_version(), 7);
        assert!(
            s2.protocol()
                .has_reader_feature(&TableFeature::DeletionVectors)
        );
        assert!(
            s2.protocol()
                .has_writer_feature(&TableFeature::DeletionVectors)
        );

        Ok(())
    }

    #[tokio::test]
    async fn restore_to_timestamp_and_commit_info() -> Result<()> {
        let session = SessionContext::new().state();
        let store = Arc::new(InMemory::new());
        let (log_store, _, _) = setup_table(store.clone(), "restore_ts").await?;

        // v1: add f1
        let f1 = put_file(&store, "f1.parquet", 111).await?;
        let s0 = load_latest(&log_store).await?;
        CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(f1.clone())])
            .build(
                Some(s0),
                log_store.clone(),
                DeltaOperation::Write {
                    mode: SaveMode::Append,
                    partition_by: None,
                    predicate: None,
                    overwrite_scope: None,
                },
            )
            .await?;

        let s1 = load_latest(&log_store).await?;
        let table = DeltaTable {
            state: Some(s1.clone()),
            config: s1.load_config().clone(),
            log_store: log_store.clone(),
        };
        let v1_ts_ms = table.get_version_timestamp(1).await?;

        // Ensure v2 has a strictly later commit timestamp.
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let f2 = put_file(&store, "f2.parquet", 222).await?;
        CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(f2.clone())])
            .build(
                Some(s1),
                log_store.clone(),
                DeltaOperation::Write {
                    mode: SaveMode::Append,
                    partition_by: None,
                    predicate: None,
                    overwrite_scope: None,
                },
            )
            .await?;

        // v3: RESTORE TO TIMESTAMP AS OF v1_ts_ms
        let s2 = load_latest(&log_store).await?;
        let batch = execute(
            &session,
            s2,
            log_store.clone(),
            &make_invocation(None, Some(v1_ts_ms * 1000)),
            &BTreeMap::new(),
        )
        .await?;
        assert_eq!(extract_metrics(&batch), (111, 1, 1, 0, 222, 0));

        let s3 = load_latest(&log_store).await?;
        assert_eq!(s3.version(), 3);
        assert_eq!(s3.adds().len(), 1);
        assert_eq!(s3.adds()[0].path, "f1.parquet");

        // Verify CommitInfo in v3 log entry.
        let bytes = log_store.read_commit_entry(3).await?.ok_or_else(|| {
            datafusion::common::internal_datafusion_err!("expected commit entry 3")
        })?;
        let actions = crate::delta_log::get_actions(3, &bytes)?;
        let commit_info = actions
            .iter()
            .find_map(|a| match a {
                crate::spec::Action::CommitInfo(info) => Some(info),
                _ => None,
            })
            .ok_or_else(|| datafusion::common::internal_datafusion_err!("expected CommitInfo"))?;
        assert_eq!(commit_info.operation.as_deref(), Some("RESTORE"));
        let params = commit_info.operation_parameters.as_ref().ok_or_else(|| {
            datafusion::common::internal_datafusion_err!("expected operationParameters")
        })?;
        assert!(params.contains_key("timestamp"));
        let metrics = commit_info
            .info
            .get("operationMetrics")
            .and_then(|v| v.as_object())
            .ok_or_else(|| {
                datafusion::common::internal_datafusion_err!("expected operationMetrics")
            })?;
        assert_eq!(
            metrics.get("tableSizeAfterRestore"),
            Some(&serde_json::json!("111"))
        );
        assert_eq!(
            metrics.get("numOfFilesAfterRestore"),
            Some(&serde_json::json!("1"))
        );
        assert_eq!(
            metrics.get("numRemovedFiles"),
            Some(&serde_json::json!("1"))
        );
        assert_eq!(
            metrics.get("numRestoredFiles"),
            Some(&serde_json::json!("0"))
        );
        assert_eq!(
            metrics.get("removedFilesSize"),
            Some(&serde_json::json!("222"))
        );
        assert_eq!(
            metrics.get("restoredFilesSize"),
            Some(&serde_json::json!("0"))
        );

        Ok(())
    }

    #[tokio::test]
    async fn restore_handles_deletion_vectors() -> Result<()> {
        let session = SessionContext::new().state();
        let store = Arc::new(InMemory::new());
        let url = Url::parse("memory://restore_dv/")
            .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
        let log_store = default_logstore(store.clone(), store.clone(), &url, &StorageConfig);
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::DeletionVectors]),
            Some(vec![TableFeature::DeletionVectors]),
        );
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::not_null("id", DataType::LONG)])?,
            vec![],
            0,
            HashMap::from([(
                "delta.enableDeletionVectors".to_string(),
                "true".to_string(),
            )]),
        )?;
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
            ])
            .build(
                None,
                log_store.clone(),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: url.to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await?;

        // v1: add f1 without DV
        let f1 = put_file(&store, "f1.parquet", 200).await?;
        let s0 = load_latest(&log_store).await?;
        CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(f1.clone())])
            .build(
                Some(s0),
                log_store.clone(),
                DeltaOperation::Write {
                    mode: SaveMode::Append,
                    partition_by: None,
                    predicate: None,
                    overwrite_scope: None,
                },
            )
            .await?;

        // v2: replace f1 with inline DV
        let mut f1_with_dv = f1.clone();
        f1_with_dv.deletion_vector = Some(DeletionVectorDescriptor {
            storage_type: StorageType::Inline,
            path_or_inline_dv: "wi^^".to_string(),
            offset: None,
            size_in_bytes: 4,
            cardinality: 1,
        });
        let s1 = load_latest(&log_store).await?;
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Remove(f1.clone().into_remove(1_700_000_002_000)),
                CommitAction::Add(f1_with_dv.clone()),
            ])
            .build(
                Some(s1),
                log_store.clone(),
                DeltaOperation::Delete { predicate: None },
            )
            .await?;

        // v3: RESTORE TO VERSION AS OF 1 -> removes (f1, Some(dv)), adds (f1, None)
        let s2 = load_latest(&log_store).await?;
        let batch = execute(
            &session,
            s2,
            log_store.clone(),
            &make_invocation(Some(1), None),
            &BTreeMap::new(),
        )
        .await?;
        assert_eq!(extract_metrics(&batch), (200, 1, 1, 1, 200, 200));

        let s3 = load_latest(&log_store).await?;
        assert_eq!(s3.adds().len(), 1);
        assert!(s3.adds()[0].deletion_vector.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn restore_error_cases_and_missing_files() -> Result<()> {
        let session = SessionContext::new().state();
        let store = Arc::new(InMemory::new());
        let (log_store, _, _) = setup_table(store.clone(), "restore_errors").await?;

        // v1: add f1
        let f1 = put_file(&store, "f1.parquet", 120).await?;
        let s0 = load_latest(&log_store).await?;
        CommitBuilder::default()
            .with_actions(vec![CommitAction::Add(f1.clone())])
            .build(
                Some(s0),
                log_store.clone(),
                DeltaOperation::Write {
                    mode: SaveMode::Append,
                    partition_by: None,
                    predicate: None,
                    overwrite_scope: None,
                },
            )
            .await?;

        // v2: remove f1
        let s1 = load_latest(&log_store).await?;
        CommitBuilder::default()
            .with_actions(vec![CommitAction::Remove(
                f1.clone().into_remove(1_700_000_002_000),
            )])
            .build(Some(s1), log_store.clone(), DeltaOperation::Truncate {})
            .await?;

        let s2 = load_latest(&log_store).await?;

        let expect_err = |res: Result<RecordBatch>| -> Result<datafusion::common::DataFusionError> {
            match res {
                Err(err) => Ok(err),
                Ok(_) => datafusion::common::internal_err!("expected restore error"),
            }
        };

        // Negative version
        let err = expect_err(
            execute(
                &session,
                s2.clone(),
                log_store.clone(),
                &make_invocation(Some(-1), None),
                &BTreeMap::new(),
            )
            .await,
        )?;
        assert!(err.to_string().contains("negative version"), "{err}");

        // Out-of-range version
        let err = expect_err(
            execute(
                &session,
                s2.clone(),
                log_store.clone(),
                &make_invocation(Some(99), None),
                &BTreeMap::new(),
            )
            .await,
        )?;
        assert!(err.to_string().contains("latest version is 2"), "{err}");

        // Neither version nor timestamp
        let err = expect_err(
            execute(
                &session,
                s2.clone(),
                log_store.clone(),
                &make_invocation(None, None),
                &BTreeMap::new(),
            )
            .await,
        )?;
        assert!(
            err.to_string()
                .contains("requires either VERSION AS OF or TIMESTAMP AS OF"),
            "{err}"
        );

        // Both version and timestamp
        let err = expect_err(
            execute(
                &session,
                s2.clone(),
                log_store.clone(),
                &make_invocation(Some(1), Some(1_700_000_000_000_000)),
                &BTreeMap::new(),
            )
            .await,
        )?;
        assert!(
            err.to_string()
                .contains("cannot specify both VERSION and TIMESTAMP"),
            "{err}"
        );

        // Timestamp before version 0
        let err = expect_err(
            execute(
                &session,
                s2.clone(),
                log_store.clone(),
                &make_invocation(None, Some(0)),
                &BTreeMap::new(),
            )
            .await,
        )?;
        assert!(
            err.to_string()
                .contains("No version of the Delta table exists"),
            "{err}"
        );

        // Physically delete f1 (simulating VACUUM) -> restore to v1 fails
        store.delete(&Path::from("f1.parquet")).await?;
        let err = expect_err(
            execute(
                &session,
                s2.clone(),
                log_store.clone(),
                &make_invocation(Some(1), None),
                &BTreeMap::new(),
            )
            .await,
        )?;
        assert!(err.to_string().contains("is missing"), "{err}");

        // With spark.sql.files.ignoreMissingFiles=true -> succeeds
        let options = BTreeMap::from([(
            "spark.sql.files.ignoreMissingFiles".to_string(),
            "true".to_string(),
        )]);
        let batch = execute(
            &session,
            s2,
            log_store.clone(),
            &make_invocation(Some(1), None),
            &options,
        )
        .await?;
        assert_eq!(extract_metrics(&batch), (120, 1, 0, 1, 0, 120));

        Ok(())
    }
}
