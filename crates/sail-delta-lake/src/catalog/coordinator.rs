// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use bytes::Bytes;
use datafusion_common::{DataFusionError, Result};
use futures::TryStreamExt;
use log::{debug, warn};
use object_store::path::Path;
use object_store::{Error as ObjectStoreError, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::lakehouse::{
    DeltaRatifiedCommitRequest, DeltaRatifiedCommitResponse, LakehouseCommitOutcome,
    LakehouseCommitRequest,
};
use sail_catalog::manager::CatalogManager;
use sail_common::spec::{SAIL_SPARK_UDT_METADATA_KEY, SPARK_METADATA_JSON_KEY};
use sail_common_datafusion::catalog::LakehouseExecutionContext;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use url::Url;

use crate::delta_log::LogStoreRef;
use crate::snapshot::DeltaSnapshotConfig;
use crate::spec::{
    CommitAction, DataType as DeltaDataType, DeltaError, DeltaOperation, Metadata, MetadataValue,
    PrimitiveType, StructField, TransactionError, commit_path, parse_commit_version,
};
use crate::table::{DeltaSnapshot, load_catalog_managed_commits_for_snapshot};
use crate::transaction::{
    CatalogManagedStagedCommit, CommitBuilder, CommitProperties, CommitReadScope, DEFAULT_RETRIES,
    PreparedConflictChecker, WinningCommitSummary, commit_retry_backoff,
};

#[derive(Debug, Clone)]
pub(crate) struct DeltaCatalogManagedTable {
    pub(crate) table_id: String,
    pub(crate) table_uri: String,
}

#[derive(Debug)]
struct UnityCommitColumnType {
    type_text: String,
    type_json: serde_json::Value,
    type_name: &'static str,
    type_precision: Option<i32>,
    type_scale: Option<i32>,
}

#[derive(Debug, Clone)]
pub(crate) struct CatalogManagedCommitResult {
    pub(crate) num_retries: u64,
}

#[derive(Debug)]
enum StateUnknownReconciliation {
    Committed,
    Conflicted,
    Unknown,
}

enum CommitAttemptOutcome {
    Committed,
    RetryableConflict(String),
    StateUnknown(CatalogError),
    Fatal(Box<CatalogResult<LakehouseCommitOutcome>>),
}

impl CommitAttemptOutcome {
    fn from_catalog_result(result: CatalogResult<LakehouseCommitOutcome>) -> Self {
        match result {
            Ok(LakehouseCommitOutcome::Committed { .. } | LakehouseCommitOutcome::Noop { .. }) => {
                Self::Committed
            }
            Ok(LakehouseCommitOutcome::RetryableConflict { message })
            | Err(CatalogError::Conflict(message)) => Self::RetryableConflict(message),
            Ok(LakehouseCommitOutcome::StateUnknown { message }) => {
                Self::StateUnknown(CatalogError::CommitStateUnknown(message.into()))
            }
            Err(err @ CatalogError::CommitStateUnknown(_)) => Self::StateUnknown(err),
            other => Self::Fatal(Box::new(other)),
        }
    }
}

/// Publish a ratified staged commit into the standard `_delta_log/{version:020}.json` path.
async fn publish_staged_commit(
    log_store: &LogStoreRef,
    staged: &CatalogManagedStagedCommit,
) -> Result<()> {
    let store = log_store.object_store(None);
    let bytes = store
        .get(&staged.staged_path)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .bytes()
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    match store
        .put_opts(
            &commit_path(staged.version),
            bytes.into(),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
        .await
    {
        Ok(_) | Err(ObjectStoreError::AlreadyExists { .. }) => Ok(()),
        Err(err) => Err(DataFusionError::External(Box::new(err))),
    }
}

/// Find the highest version `v <= end_version` such that every commit `0..=v` is published
/// in `_delta_log/` using a single directory listing instead of `O(N)` sequential `HEAD` calls.
async fn latest_published_backfilled_version(
    log_store: &LogStoreRef,
    end_version: i64,
) -> Result<Option<i64>> {
    if end_version < 0 {
        return Ok(None);
    }

    let store = log_store.object_store(None);
    let log_dir = Path::from("_delta_log");
    let mut published = HashSet::new();
    let mut stream = store.list(Some(&log_dir));
    while let Some(meta) = stream
        .try_next()
        .await
        .map_err(|err| DataFusionError::External(Box::new(err)))?
    {
        if let Some(rel) = meta.location.as_ref().strip_prefix("_delta_log/")
            && !rel.contains('/')
            && let Some(version) = parse_commit_version(rel)
            && version <= end_version
        {
            published.insert(version);
        }
    }

    let mut latest = None;
    for version in 0..=end_version {
        if published.contains(&version) {
            latest = Some(version);
        } else {
            break;
        }
    }
    Ok(latest)
}

pub(crate) struct DeltaCatalogCommitCoordinator<'a, C: SessionExtensionAccessor + ?Sized> {
    context: &'a C,
    catalog_table: &'a [String],
}

impl<'a, C: SessionExtensionAccessor + ?Sized> DeltaCatalogCommitCoordinator<'a, C> {
    pub(crate) fn new(context: &'a C, catalog_table: &'a [String]) -> Self {
        Self {
            context,
            catalog_table,
        }
    }

    pub(crate) async fn get_ratified_commits(
        &self,
        lakehouse_table: &LakehouseExecutionContext,
        table_uri: impl Into<String>,
        start_version: i64,
        end_version: Option<i64>,
    ) -> Result<DeltaRatifiedCommitResponse> {
        let manager = self.context.extension::<CatalogManager>()?;
        manager
            .get_delta_ratified_commits(
                self.catalog_table,
                DeltaRatifiedCommitRequest {
                    context: lakehouse_table.clone(),
                    table_uri: table_uri.into(),
                    start_version,
                    end_version,
                },
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }

    async fn commit_staged_raw(
        &self,
        lakehouse_table: &LakehouseExecutionContext,
        table: &DeltaCatalogManagedTable,
        staged: &CatalogManagedStagedCommit,
        actions: &[CommitAction],
        latest_backfilled_version: Option<i64>,
    ) -> Result<CatalogResult<LakehouseCommitOutcome>> {
        let manager = self.context.extension::<CatalogManager>()?;
        let update =
            delta_catalog_managed_commit_update(table, staged, actions, latest_backfilled_version)?;
        Ok(manager
            .commit_lakehouse_table(
                self.catalog_table,
                LakehouseCommitRequest {
                    context: lakehouse_table.clone(),
                    format: "delta".to_string(),
                    requirements: vec![],
                    updates: vec![update],
                    payload: None,
                },
            )
            .await)
    }

    async fn read_intervening_commit_bytes(
        &self,
        lakehouse_table: &LakehouseExecutionContext,
        table: &DeltaCatalogManagedTable,
        log_store: &LogStoreRef,
        version: i64,
        ratified_by_version: &BTreeMap<i64, String>,
    ) -> Result<Bytes> {
        let store = log_store.object_store(None);
        if let Some(file_name) = ratified_by_version.get(&version) {
            let staged_path = object_store::path::Path::from(format!(
                "_delta_log/_staged_commits/{file_name}"
            ));
            match store.get(&staged_path).await {
                Ok(res) => {
                    return res
                        .bytes()
                        .await
                        .map_err(|e| DataFusionError::External(Box::new(e)));
                }
                Err(ObjectStoreError::NotFound { .. }) => {
                    // Fall through to published commit if it was already backfilled and cleaned up.
                }
                Err(err) => return Err(DataFusionError::External(Box::new(err))),
            }
        }
        if let Some(bytes) = log_store
            .read_commit_entry(version)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
        {
            return Ok(bytes);
        }
        let response = self
            .get_ratified_commits(
                lakehouse_table,
                table.table_uri.clone(),
                version,
                Some(version),
            )
            .await?;
        if let Some(commit) = response.commits.into_iter().find(|c| c.version == version) {
            let staged_path = object_store::path::Path::from(format!(
                "_delta_log/_staged_commits/{}",
                commit.file_name
            ));
            let res = store
                .get(&staged_path)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            return res
                .bytes()
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)));
        }
        Err(DataFusionError::External(Box::new(
            DeltaError::MissingVersion,
        )))
    }

    async fn reconcile_unknown_commit_state(
        &self,
        lakehouse_table: &LakehouseExecutionContext,
        table: &DeltaCatalogManagedTable,
        log_store: &LogStoreRef,
        staged: &CatalogManagedStagedCommit,
    ) -> StateUnknownReconciliation {
        let Ok(response) = self
            .get_ratified_commits(
                lakehouse_table,
                table.table_uri.clone(),
                staged.version,
                Some(staged.version),
            )
            .await
        else {
            return StateUnknownReconciliation::Unknown;
        };

        if let Some(commit) = response
            .commits
            .into_iter()
            .find(|c| c.version == staged.version)
        {
            return if commit.file_name == staged.file_name {
                StateUnknownReconciliation::Committed
            } else {
                StateUnknownReconciliation::Conflicted
            };
        }

        if response.latest_table_version >= staged.version {
            let store = log_store.object_store(None);
            let published = async { store.get(&commit_path(staged.version)).await?.bytes().await }
                .await;
            let local = async { store.get(&staged.staged_path).await?.bytes().await }.await;
            if let (Ok(published_bytes), Ok(local_bytes)) = (published, local) {
                return if published_bytes == local_bytes {
                    StateUnknownReconciliation::Committed
                } else {
                    StateUnknownReconciliation::Conflicted
                };
            }
        }

        StateUnknownReconciliation::Unknown
    }

    async fn cleanup_staged_commit(log_store: &LogStoreRef, staged: &CatalogManagedStagedCommit) {
        if let Err(err) = log_store.object_store(None).delete(&staged.staged_path).await
            && !matches!(err, ObjectStoreError::NotFound { .. })
        {
            warn!(
                "Failed to clean up unratified staged Delta commit {}: {err}",
                staged.staged_path
            );
        }
    }

    /// Stage, ratify, and publish a catalog-managed Delta commit with optimistic
    /// concurrency conflict checking, jittered retries, and CommitStateUnknown reconciliation.
    #[expect(clippy::too_many_arguments)]
    pub(crate) async fn commit_with_conflict_resolution(
        &self,
        lakehouse_table: &LakehouseExecutionContext,
        table: &DeltaCatalogManagedTable,
        table_url: &Url,
        log_store: &LogStoreRef,
        initial_snapshot: Arc<DeltaSnapshot>,
        actions: Vec<CommitAction>,
        operation: DeltaOperation,
        commit_properties: CommitProperties,
        read_scope: Option<CommitReadScope>,
    ) -> Result<CatalogManagedCommitResult> {
        let max_retries = DEFAULT_RETRIES;
        let total_attempts = max_retries + 1;
        let effective_read_scope =
            read_scope.unwrap_or_else(|| CommitReadScope::infer(&actions, &operation));
        let conflict_checker = PreparedConflictChecker::new(
            initial_snapshot.as_ref(),
            &actions,
            &effective_read_scope,
            Some(&operation),
        );

        let mut current_snapshot = Arc::clone(&initial_snapshot);

        for attempt_number in 1..=total_attempts {
            let start_version = (current_snapshot.version() + 1).max(1);
            let response = self
                .get_ratified_commits(
                    lakehouse_table,
                    table.table_uri.clone(),
                    start_version,
                    None,
                )
                .await?;
            let latest_catalog_version = response.latest_table_version;

            if latest_catalog_version >= 0 && latest_catalog_version < current_snapshot.version() {
                return Err(DataFusionError::Internal(format!(
                    "catalog-managed Delta commit snapshot version {} is newer than catalog latest ratified version {latest_catalog_version}",
                    current_snapshot.version()
                )));
            }

            if latest_catalog_version > current_snapshot.version() {
                let ratified_by_version: BTreeMap<i64, String> = response
                    .commits
                    .into_iter()
                    .map(|c| (c.version, c.file_name))
                    .collect();

                for v in (current_snapshot.version() + 1)..=latest_catalog_version {
                    let bytes = self
                        .read_intervening_commit_bytes(
                            lakehouse_table,
                            table,
                            log_store,
                            v,
                            &ratified_by_version,
                        )
                        .await?;
                    let summary = WinningCommitSummary::from_bytes(v, &bytes)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    if let Err(conflict) = conflict_checker.check_winning_commit(&summary) {
                        return Err(DataFusionError::External(Box::new(
                            DeltaError::Transaction(TransactionError::CommitConflict(conflict)),
                        )));
                    }
                }

                let catalog_managed_commits = load_catalog_managed_commits_for_snapshot(
                    self.context,
                    lakehouse_table,
                    table_url,
                    log_store.clone(),
                    Some(latest_catalog_version),
                )
                .await?;
                let refreshed = DeltaSnapshot::try_new(
                    log_store.as_ref(),
                    DeltaSnapshotConfig {
                        require_files: false,
                        catalog_managed_commits,
                        ..Default::default()
                    },
                    Some(latest_catalog_version),
                    None,
                )
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
                current_snapshot = Arc::new(refreshed);
            }

            let staged = CommitBuilder::from(commit_properties.clone())
                .with_actions(actions.clone())
                .with_read_scope(effective_read_scope.clone())
                .build(
                    Some(Arc::clone(&current_snapshot)),
                    log_store.clone(),
                    operation.clone(),
                )
                .into_staged_commit_future_with_catalog_latest_version(latest_catalog_version)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;

            let latest_backfilled_version =
                latest_published_backfilled_version(log_store, staged.version - 1).await?;

            let raw_outcome = self
                .commit_staged_raw(
                    lakehouse_table,
                    table,
                    &staged,
                    &actions,
                    latest_backfilled_version,
                )
                .await?;

            match CommitAttemptOutcome::from_catalog_result(raw_outcome) {
                CommitAttemptOutcome::Committed => {
                    if let Err(err) = publish_staged_commit(log_store, &staged).await {
                        warn!(
                            "Failed to publish catalog-managed Delta commit version {} after catalog ratification: {err}",
                            staged.version
                        );
                    }
                    let num_retries = (attempt_number - 1) as u64;
                    debug!(
                        "Ratified catalog-managed Delta commit version {} after {} retries",
                        staged.version, num_retries
                    );
                    return Ok(CatalogManagedCommitResult { num_retries });
                }
                CommitAttemptOutcome::RetryableConflict(message) => {
                    Self::cleanup_staged_commit(log_store, &staged).await;
                    if attempt_number < total_attempts {
                        warn!(
                            "Delta catalog-managed commit conflict at version {} (attempt {attempt_number}/{total_attempts}): {message}; retrying",
                            staged.version
                        );
                        commit_retry_backoff(attempt_number).await;
                        continue;
                    }
                    return Err(DataFusionError::External(Box::new(
                        DeltaError::Transaction(TransactionError::MaxCommitAttempts(
                            max_retries as i32,
                        )),
                    )));
                }
                CommitAttemptOutcome::StateUnknown(unknown_err) => {
                    match self
                        .reconcile_unknown_commit_state(lakehouse_table, table, log_store, &staged)
                        .await
                    {
                        StateUnknownReconciliation::Committed => {
                            if let Err(err) = publish_staged_commit(log_store, &staged).await {
                                warn!(
                                    "Failed to publish reconciled catalog-managed Delta commit version {}: {err}",
                                    staged.version
                                );
                            }
                            return Ok(CatalogManagedCommitResult {
                                num_retries: (attempt_number - 1) as u64,
                            });
                        }
                        StateUnknownReconciliation::Conflicted => {
                            Self::cleanup_staged_commit(log_store, &staged).await;
                            if attempt_number < total_attempts {
                                commit_retry_backoff(attempt_number).await;
                                continue;
                            }
                            return Err(DataFusionError::External(Box::new(
                                DeltaError::Transaction(TransactionError::MaxCommitAttempts(
                                    max_retries as i32,
                                )),
                            )));
                        }
                        StateUnknownReconciliation::Unknown => {
                            // Retain the staged file for external reconciliation.
                            return Err(DataFusionError::External(Box::new(unknown_err)));
                        }
                    }
                }
                CommitAttemptOutcome::Fatal(other) => {
                    Self::cleanup_staged_commit(log_store, &staged).await;
                    return map_commit_outcome(*other).map(|()| CatalogManagedCommitResult {
                        num_retries: (attempt_number - 1) as u64,
                    });
                }
            }
        }

        Err(DataFusionError::External(Box::new(
            DeltaError::Transaction(TransactionError::MaxCommitAttempts(max_retries as i32)),
        )))
    }
}

fn map_commit_outcome(outcome: CatalogResult<LakehouseCommitOutcome>) -> Result<()> {
    match outcome {
        Ok(LakehouseCommitOutcome::Committed { .. } | LakehouseCommitOutcome::Noop { .. }) => {
            Ok(())
        }
        Ok(LakehouseCommitOutcome::RetryableConflict { message }) => Err(
            DataFusionError::Execution(format!("Delta catalog commit conflict: {message}")),
        ),
        Ok(LakehouseCommitOutcome::StateUnknown { message }) => Err(DataFusionError::External(
            Box::new(CatalogError::CommitStateUnknown(message.into())),
        )),
        Ok(LakehouseCommitOutcome::Rejected { message }) => Err(DataFusionError::External(
            Box::new(CatalogError::CommitRejected(message)),
        )),
        Err(CatalogError::Conflict(message)) => Err(DataFusionError::Execution(format!(
            "Delta catalog commit conflict: {message}"
        ))),
        Err(other) => Err(DataFusionError::External(Box::new(other))),
    }
}

fn delta_catalog_managed_commit_update(
    table: &DeltaCatalogManagedTable,
    staged: &CatalogManagedStagedCommit,
    actions: &[CommitAction],
    latest_backfilled_version: Option<i64>,
) -> Result<serde_json::Value> {
    let mut update = serde_json::json!({
        "table_id": table.table_id,
        "table_uri": table.table_uri,
        "commit_info": {
            "version": staged.version,
            "timestamp": staged.in_commit_timestamp,
            "file_name": staged.file_name,
            "file_size": staged.file_size,
            "file_modification_timestamp": staged.file_modification_timestamp,
        }
    });
    if let Some(latest_backfilled_version) = latest_backfilled_version {
        update["latest_backfilled_version"] = serde_json::json!(latest_backfilled_version);
    }
    if let Some(metadata) = unity_commit_metadata(actions)? {
        update["metadata"] = metadata;
    }
    Ok(update)
}

fn unity_commit_metadata(actions: &[CommitAction]) -> Result<Option<serde_json::Value>> {
    let Some(metadata) = actions.iter().rev().find_map(|action| match action {
        CommitAction::Metadata(metadata) => Some(metadata),
        _ => None,
    }) else {
        return Ok(None);
    };

    let schema = metadata
        .parse_schema()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let columns = schema
        .fields()
        .enumerate()
        .map(|(position, field)| unity_column_info(metadata, field, position))
        .collect::<Result<Vec<_>>>()?;

    let mut out = serde_json::Map::new();
    if let Some(description) = metadata.description() {
        out.insert(
            "description".to_string(),
            serde_json::Value::String(description.to_string()),
        );
    }
    out.insert(
        "schema".to_string(),
        serde_json::json!({
            "columns": columns,
        }),
    );
    if !metadata.configuration().is_empty() {
        out.insert(
            "properties".to_string(),
            serde_json::json!({
                "properties": metadata.configuration(),
            }),
        );
    }

    Ok(Some(serde_json::Value::Object(out)))
}

fn unity_column_info(
    metadata: &Metadata,
    field: &StructField,
    position: usize,
) -> Result<serde_json::Value> {
    let column_type = unity_column_type(field.data_type())?;
    let mut column = serde_json::json!({
        "name": field.name(),
        "nullable": field.is_nullable(),
        "position": i32::try_from(position).unwrap_or(i32::MAX),
        "type_text": column_type.type_text,
        "type_json": unity_struct_field_type_json(field)?.to_string(),
        "type_name": column_type.type_name,
    });

    if let Some(precision) = column_type.type_precision {
        column["type_precision"] = serde_json::json!(precision);
    }
    if let Some(scale) = column_type.type_scale {
        column["type_scale"] = serde_json::json!(scale);
    }
    if let Some(partition_index) = metadata
        .partition_columns()
        .iter()
        .position(|column| column.eq_ignore_ascii_case(field.name()))
    {
        column["partition_index"] =
            serde_json::json!(i32::try_from(partition_index).unwrap_or(i32::MAX));
    }
    if let Some(MetadataValue::String(comment)) = field.metadata().get("comment") {
        column["comment"] = serde_json::Value::String(comment.clone());
    }

    Ok(column)
}

fn unity_struct_field_type_json(field: &StructField) -> Result<serde_json::Value> {
    Ok(serde_json::json!({
        "name": field.name(),
        "type": spark_delta_data_type_json(field.data_type())?,
        "nullable": field.is_nullable(),
        "metadata": unity_field_metadata(field)?,
    }))
}

fn spark_delta_data_type_json(data_type: &DeltaDataType) -> Result<serde_json::Value> {
    match data_type {
        DeltaDataType::Primitive(primitive) => Ok(spark_delta_primitive_json(primitive)),
        DeltaDataType::Array(array) => Ok(serde_json::json!({
            "type": "array",
            "elementType": spark_delta_data_type_json(array.element_type())?,
            "containsNull": array.contains_null(),
        })),
        DeltaDataType::Struct(struct_type) => {
            let fields = struct_type
                .fields()
                .map(unity_struct_field_type_json)
                .collect::<Result<Vec<_>>>()?;
            Ok(serde_json::json!({
                "type": "struct",
                "fields": fields,
            }))
        }
        DeltaDataType::Map(map) => Ok(serde_json::json!({
            "type": "map",
            "keyType": spark_delta_data_type_json(map.key_type())?,
            "valueType": spark_delta_data_type_json(map.value_type())?,
            "valueContainsNull": map.value_contains_null(),
        })),
        DeltaDataType::Variant(_) => Err(DataFusionError::NotImplemented(
            "Unity Catalog metadata payloads for Delta variant columns".to_string(),
        )),
    }
}

fn spark_delta_primitive_json(primitive: &PrimitiveType) -> serde_json::Value {
    let type_name = match primitive {
        PrimitiveType::String => "string".to_string(),
        PrimitiveType::Long => "long".to_string(),
        PrimitiveType::Integer => "integer".to_string(),
        PrimitiveType::Short => "short".to_string(),
        PrimitiveType::Byte => "byte".to_string(),
        PrimitiveType::Float => "float".to_string(),
        PrimitiveType::Double => "double".to_string(),
        PrimitiveType::Boolean => "boolean".to_string(),
        PrimitiveType::Binary => "binary".to_string(),
        PrimitiveType::Date => "date".to_string(),
        PrimitiveType::Timestamp => "timestamp".to_string(),
        PrimitiveType::TimestampNtz => "timestamp_ntz".to_string(),
        PrimitiveType::Decimal(decimal) => {
            format!("decimal({},{})", decimal.precision(), decimal.scale())
        }
    };
    serde_json::Value::String(type_name)
}

fn unity_column_type(data_type: &DeltaDataType) -> Result<UnityCommitColumnType> {
    match data_type {
        DeltaDataType::Primitive(primitive) => Ok(unity_primitive_column_type(primitive)),
        DeltaDataType::Array(array) => {
            let element_type = unity_column_type(array.element_type())?;
            Ok(UnityCommitColumnType {
                type_text: format!("array<{}>", element_type.type_text),
                type_json: serde_json::json!({
                    "type": {
                        "type": "array",
                        "elementType": element_type.type_json,
                        "containsNull": array.contains_null(),
                    },
                }),
                type_name: "ARRAY",
                type_precision: None,
                type_scale: None,
            })
        }
        DeltaDataType::Struct(struct_type) => {
            let mut type_text_parts = Vec::new();
            let mut fields = Vec::new();
            for field in struct_type.fields() {
                let field_type = unity_column_type(field.data_type())?;
                type_text_parts.push(format!("{}:{}", field.name(), field_type.type_text));
                fields.push(serde_json::json!({
                    "name": field.name(),
                    "type": field_type.type_json,
                    "nullable": field.is_nullable(),
                    "metadata": unity_field_metadata(field)?,
                }));
            }
            Ok(UnityCommitColumnType {
                type_text: format!("struct<{}>", type_text_parts.join(",")),
                type_json: serde_json::json!({
                    "type": {
                        "type": "struct",
                        "fields": fields,
                    },
                }),
                type_name: "STRUCT",
                type_precision: None,
                type_scale: None,
            })
        }
        DeltaDataType::Map(map) => {
            let key_type = unity_column_type(map.key_type())?;
            let value_type = unity_column_type(map.value_type())?;
            Ok(UnityCommitColumnType {
                type_text: format!("map<{},{}>", key_type.type_text, value_type.type_text),
                type_json: serde_json::json!({
                    "type": {
                        "type": "map",
                        "keyType": key_type.type_json,
                        "valueType": value_type.type_json,
                        "valueContainsNull": map.value_contains_null(),
                    },
                }),
                type_name: "MAP",
                type_precision: None,
                type_scale: None,
            })
        }
        DeltaDataType::Variant(_) => Err(DataFusionError::NotImplemented(
            "Unity Catalog metadata payloads for Delta variant columns".to_string(),
        )),
    }
}

fn unity_primitive_column_type(primitive: &PrimitiveType) -> UnityCommitColumnType {
    let (type_text, type_name) = match primitive {
        PrimitiveType::String => ("string".to_string(), "STRING"),
        PrimitiveType::Long => ("long".to_string(), "LONG"),
        PrimitiveType::Integer => ("int".to_string(), "INT"),
        PrimitiveType::Short => ("short".to_string(), "SHORT"),
        PrimitiveType::Byte => ("byte".to_string(), "BYTE"),
        PrimitiveType::Float => ("float".to_string(), "FLOAT"),
        PrimitiveType::Double => ("double".to_string(), "DOUBLE"),
        PrimitiveType::Boolean => ("boolean".to_string(), "BOOLEAN"),
        PrimitiveType::Binary => ("binary".to_string(), "BINARY"),
        PrimitiveType::Date => ("date".to_string(), "DATE"),
        PrimitiveType::Timestamp => ("timestamp".to_string(), "TIMESTAMP"),
        PrimitiveType::TimestampNtz => ("timestamp_ntz".to_string(), "TIMESTAMP_NTZ"),
        PrimitiveType::Decimal(decimal) => {
            return UnityCommitColumnType {
                type_text: format!("decimal({},{})", decimal.precision(), decimal.scale()),
                type_json: serde_json::json!({
                    "type": {
                        "type": "decimal",
                        "precision": decimal.precision(),
                        "scale": decimal.scale(),
                    },
                }),
                type_name: "DECIMAL",
                type_precision: Some(i32::from(decimal.precision())),
                type_scale: Some(i32::from(decimal.scale())),
            };
        }
    };

    UnityCommitColumnType {
        type_json: serde_json::Value::String(type_text.clone()),
        type_text,
        type_name,
        type_precision: None,
        type_scale: None,
    }
}

fn unity_field_metadata(field: &StructField) -> Result<serde_json::Value> {
    let mut out = if let Some(value) = field.metadata().get(SPARK_METADATA_JSON_KEY) {
        match spark_metadata_value_json(value)? {
            serde_json::Value::Object(object) => object,
            other => {
                return Err(DataFusionError::External(Box::new(
                    CatalogError::InvalidArgument(format!(
                        "{SPARK_METADATA_JSON_KEY} must contain a JSON object, got {other:?}",
                    )),
                )));
            }
        }
    } else {
        serde_json::Map::new()
    };

    for (key, value) in field.metadata() {
        if key == SPARK_METADATA_JSON_KEY || key == SAIL_SPARK_UDT_METADATA_KEY {
            continue;
        }
        out.entry(key.clone())
            .or_insert(metadata_value_json(value)?);
    }

    Ok(serde_json::Value::Object(out))
}

fn spark_metadata_value_json(value: &MetadataValue) -> Result<serde_json::Value> {
    match value {
        MetadataValue::String(value) => serde_json::from_str(value).map_err(|e| {
            DataFusionError::External(Box::new(CatalogError::InvalidArgument(format!(
                "{SPARK_METADATA_JSON_KEY} contains invalid JSON: {e}",
            ))))
        }),
        other => metadata_value_json(other),
    }
}

fn metadata_value_json(value: &MetadataValue) -> Result<serde_json::Value> {
    match value {
        MetadataValue::Number(value) => Ok(serde_json::Value::Number((*value).into())),
        MetadataValue::String(value) => Ok(serde_json::Value::String(value.clone())),
        MetadataValue::Boolean(value) => Ok(serde_json::Value::Bool(*value)),
        MetadataValue::Other(value) => Ok(value.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn definite_commit_rejection_preserves_its_typed_outcome() -> Result<()> {
        match map_commit_outcome(Ok(LakehouseCommitOutcome::Rejected {
            message: "policy denied".to_string(),
        })) {
            Err(DataFusionError::External(error)) => {
                let error = error.downcast_ref::<CatalogError>().ok_or_else(|| {
                    DataFusionError::Internal("expected typed catalog error".to_string())
                })?;
                assert!(
                    matches!(error, CatalogError::CommitRejected(message) if message == "policy denied")
                );
                Ok(())
            }
            Err(error) => Err(error),
            Ok(()) => Err(DataFusionError::Internal(
                "definite commit rejection unexpectedly succeeded".to_string(),
            )),
        }
    }
}
