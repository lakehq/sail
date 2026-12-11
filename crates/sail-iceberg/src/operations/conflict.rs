// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::arrow::array::{Array, BooleanArray};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::physical_expr::PhysicalExpr;
use datafusion_common::{DataFusionError, Result, ScalarValue, plan_err};

use crate::io::{StoreContext, load_manifest, load_snapshot_manifest_list};
use crate::spec::manifest::ManifestStatus;
use crate::spec::manifest_list::ManifestContentType;
use crate::spec::transform::Transform;
use crate::spec::{
    DataFile, Literal, Operation, PartitionKey, PartitionSpec, Schema as IcebergSchema, Snapshot,
    StructType, TableMetadata, Type,
};
use crate::table::files::inherit_manifest_entries;
use crate::utils::conversions::to_scalar;

pub(crate) const COMMIT_NUM_RETRIES: &str = "commit.retry.num-retries";
pub(crate) const COMMIT_MIN_RETRY_WAIT_MS: &str = "commit.retry.min-wait-ms";
pub(crate) const COMMIT_MAX_RETRY_WAIT_MS: &str = "commit.retry.max-wait-ms";
pub(crate) const COMMIT_TOTAL_RETRY_TIME_MS: &str = "commit.retry.total-timeout-ms";

pub(crate) const DEFAULT_COMMIT_NUM_RETRIES: usize = 20;
pub(crate) const DEFAULT_COMMIT_MIN_RETRY_WAIT_MS: u64 = 100;
pub(crate) const DEFAULT_COMMIT_MAX_RETRY_WAIT_MS: u64 = 60_000;
pub(crate) const DEFAULT_COMMIT_TOTAL_RETRY_TIME_MS: u64 = 1_800_000;

/// Retry and exponential-backoff configuration for Iceberg OCC commits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CommitRetryPolicy {
    pub num_retries: usize,
    pub min_wait_ms: u64,
    pub max_wait_ms: u64,
    pub total_timeout_ms: u64,
}

impl Default for CommitRetryPolicy {
    fn default() -> Self {
        Self {
            num_retries: DEFAULT_COMMIT_NUM_RETRIES,
            min_wait_ms: DEFAULT_COMMIT_MIN_RETRY_WAIT_MS,
            max_wait_ms: DEFAULT_COMMIT_MAX_RETRY_WAIT_MS,
            total_timeout_ms: DEFAULT_COMMIT_TOTAL_RETRY_TIME_MS,
        }
    }
}

impl CommitRetryPolicy {
    pub(crate) fn from_properties(properties: &HashMap<String, String>) -> Self {
        let defaults = Self::default();
        let num_retries = properties
            .get(COMMIT_NUM_RETRIES)
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(defaults.num_retries);
        let min_wait_ms = properties
            .get(COMMIT_MIN_RETRY_WAIT_MS)
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(defaults.min_wait_ms);
        let max_wait_ms = properties
            .get(COMMIT_MAX_RETRY_WAIT_MS)
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(defaults.max_wait_ms)
            .max(min_wait_ms);
        let total_timeout_ms = properties
            .get(COMMIT_TOTAL_RETRY_TIME_MS)
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(defaults.total_timeout_ms);
        Self {
            num_retries,
            min_wait_ms,
            max_wait_ms,
            total_timeout_ms,
        }
    }

    pub(crate) fn max_attempts(&self) -> usize {
        self.num_retries.saturating_add(1)
    }

    pub(crate) fn remaining_timeout(&self, started: Instant) -> Option<Duration> {
        Duration::from_millis(self.total_timeout_ms)
            .checked_sub(started.elapsed())
            .filter(|remaining| !remaining.is_zero())
    }

    pub(crate) fn backoff_duration(&self, attempt: usize) -> Duration {
        if self.min_wait_ms == 0 || self.max_wait_ms == 0 {
            return Duration::ZERO;
        }
        let exp = 2u64.saturating_pow(attempt.saturating_sub(1).min(20) as u32);
        let cap = self.min_wait_ms.saturating_mul(exp).min(self.max_wait_ms);
        // Full jitter in [0, cap] to spread concurrent writers evenly under contention.
        let bytes = *uuid::Uuid::new_v4().as_bytes();
        let random = u64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]);
        let delay_ms = cap.checked_add(1).map_or(random, |bound| random % bound);
        Duration::from_millis(delay_ms)
    }

    /// Wait for the retry backoff bounded by the remaining total timeout budget.
    ///
    /// Returns `true` if another attempt is still within both the retry count and total timeout
    /// budget after waiting, or `false` if retrying must stop.
    pub(crate) async fn wait_for_retry(&self, attempt: usize, started: Instant) -> bool {
        if attempt >= self.max_attempts() {
            return false;
        }
        let Some(remaining) = self.remaining_timeout(started) else {
            return false;
        };
        let duration = self.backoff_duration(attempt).min(remaining);
        if !duration.is_zero() {
            if tokio::runtime::Handle::try_current().is_ok() {
                tokio::time::sleep(duration).await;
            } else {
                std::thread::sleep(duration);
            }
        }
        self.remaining_timeout(started).is_some()
    }
}

/// Identity-partition predicate captured at planning time for predicate overwrites (`OverwriteIf`).
#[derive(Debug, Clone)]
pub struct OverwriteFilter {
    pub predicate: Arc<dyn PhysicalExpr>,
    pub probe_schema: SchemaRef,
}

impl OverwriteFilter {
    pub fn new(predicate: Arc<dyn PhysicalExpr>, probe_schema: SchemaRef) -> Self {
        Self {
            predicate,
            probe_schema,
        }
    }

    pub fn matches_file(
        &self,
        file: &DataFile,
        schema: &IcebergSchema,
        default_spec: &PartitionSpec,
        identity_fields: &HashMap<i32, usize>,
    ) -> Result<bool> {
        if file.partition_spec_id != default_spec.spec_id()
            || file.partition.len() != default_spec.fields().len()
        {
            return Err(DataFusionError::NotImplemented(
                "predicate overwrite is not supported for Iceberg tables with incomparable live partition specs"
                    .to_string(),
            ));
        }
        let columns = self
            .probe_schema
            .fields()
            .iter()
            .map(|arrow_field| {
                let scalar = schema
                    .field_by_name(arrow_field.name())
                    .and_then(|field| {
                        identity_fields
                            .get(&field.id)
                            .copied()
                            .and_then(|index| file.partition.get(index))
                            .and_then(Option::as_ref)
                            .map(|literal| to_scalar(literal, &field.field_type))
                    })
                    .unwrap_or_else(|| ScalarValue::try_from(arrow_field.data_type()));
                scalar?.to_array_of_size(1)
            })
            .collect::<Result<Vec<_>>>()?;
        let batch = RecordBatch::try_new(Arc::clone(&self.probe_schema), columns)?;
        let result = self.predicate.evaluate(&batch)?.into_array(1)?;
        let result = result
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Plan(
                    "Iceberg predicate overwrite condition must evaluate to boolean".to_string(),
                )
            })?;
        Ok(result.len() == 1 && !result.is_null(0) && result.value(0))
    }
}

pub(crate) fn identity_partition_fields(spec: &PartitionSpec) -> HashMap<i32, usize> {
    spec.fields()
        .iter()
        .enumerate()
        .filter_map(|(index, field)| {
            matches!(field.transform, Transform::Identity).then_some((field.source_id, index))
        })
        .collect()
}

pub(crate) fn is_unpartitioned_spec(spec: &PartitionSpec) -> bool {
    spec.fields().is_empty()
        || spec
            .fields()
            .iter()
            .all(|field| matches!(field.transform, Transform::Void))
}

pub(crate) fn canonical_partition_key(
    file: &DataFile,
    partition_type: &StructType,
) -> Result<PartitionKey> {
    let values = file
        .partition
        .iter()
        .zip(partition_type.fields())
        .map(|(value, field)| {
            let Some(Literal::Primitive(value)) = value else {
                return match value {
                    None => Ok(None),
                    Some(_) => Err(DataFusionError::Plan(
                        "Iceberg partition values must be primitive literals".to_string(),
                    )),
                };
            };
            let Type::Primitive(expected_type) = field.field_type.as_ref() else {
                return Err(DataFusionError::Plan(
                    "Iceberg partition fields must have primitive result types".to_string(),
                ));
            };
            let value = expected_type
                .promote_literal(value)
                .ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "Iceberg partition value {value:?} is incompatible with {expected_type}"
                    ))
                })?
                .into_owned();
            Ok(Some(Literal::Primitive(value)))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(PartitionKey::new(file.partition_spec_id, &values))
}

/// Return all snapshots strictly after `starting_snapshot_id` along the current branch ancestry.
///
/// Mirrors Apache Iceberg `MergingSnapshotProducer.validationHistory`: if `starting_snapshot_id`
/// is not an ancestor of the current snapshot (e.g. concurrent rollback or expiration), returns
/// a conflict error.
pub(crate) fn snapshots_since<'a>(
    table_meta: &'a TableMetadata,
    target: &crate::wap::SnapshotCommitTarget,
    starting_snapshot_id: Option<i64>,
) -> Result<Vec<&'a Snapshot>> {
    let starting_snapshot_id = starting_snapshot_id.filter(|id| *id >= 0);
    let Some(current) = crate::wap::target_snapshot(table_meta, target)? else {
        return match starting_snapshot_id {
            None => Ok(Vec::new()),
            Some(expected) => plan_err!(
                "Iceberg commit failed: cannot determine history between starting snapshot Some({expected}) and empty table"
            ),
        };
    };

    if Some(current.snapshot_id) == starting_snapshot_id {
        return Ok(Vec::new());
    }

    let mut intervening = Vec::new();
    let mut visited = HashSet::new();
    let mut cursor = Some(current);

    while let Some(snapshot) = cursor {
        if Some(snapshot.snapshot_id) == starting_snapshot_id {
            return Ok(intervening);
        }
        if !visited.insert(snapshot.snapshot_id) {
            return plan_err!(
                "Iceberg commit failed: detected cycle in snapshot ancestry at snapshot {}",
                snapshot.snapshot_id
            );
        }
        intervening.push(snapshot);
        let parent_id = snapshot.parent_snapshot_id;
        if parent_id == starting_snapshot_id {
            return Ok(intervening);
        }
        cursor = parent_id.and_then(|parent_id| {
            table_meta
                .snapshots
                .iter()
                .find(|s| s.snapshot_id == parent_id)
        });
    }

    plan_err!(
        "Iceberg commit failed: cannot determine history between starting snapshot {:?} and the last known ancestor {:?}",
        starting_snapshot_id,
        intervening.last().map(|s| s.snapshot_id)
    )
}

/// Validate that no intervening snapshot since `starting_snapshot_id` added or deleted data files
/// or added delete files in any partition touched by a dynamic partition overwrite.
pub(crate) async fn validate_dynamic_partition_overwrite(
    store_ctx: &StoreContext,
    table_meta: &TableMetadata,
    target: &crate::wap::SnapshotCommitTarget,
    starting_snapshot_id: Option<i64>,
    added_data_files: &[DataFile],
    default_spec: &PartitionSpec,
    schema: &IcebergSchema,
) -> Result<()> {
    if added_data_files.is_empty() {
        return Ok(());
    }
    let intervening = snapshots_since(table_meta, target, starting_snapshot_id)?;
    if intervening.is_empty() {
        return Ok(());
    }

    let default_spec_id = default_spec.spec_id();
    let partition_field_count = default_spec.fields().len();
    if added_data_files.iter().any(|file| {
        file.partition_spec_id != default_spec_id || file.partition.len() != partition_field_count
    }) {
        return plan_err!(
            "dynamic partition overwrite produced files that do not match the default Iceberg partition spec {default_spec_id}"
        );
    }

    let unpartitioned = is_unpartitioned_spec(default_spec);
    let (partition_type, touched_partitions) = if unpartitioned {
        (None, HashSet::new())
    } else {
        let partition_type = default_spec
            .partition_type(schema)
            .map_err(DataFusionError::Plan)?;
        let touched = added_data_files
            .iter()
            .map(|file| canonical_partition_key(file, &partition_type))
            .collect::<Result<HashSet<_>>>()?;
        (Some(partition_type), touched)
    };

    validate_intervening_snapshots(store_ctx, &intervening, |file, kind, snapshot_id| {
        if unpartitioned {
            return plan_err!(
                "Iceberg commit conflict: found conflicting {kind} file '{}' in unpartitioned table (snapshot {snapshot_id})",
                file.file_path
            );
        }
        if file.partition_spec_id != default_spec_id
            || file.partition.len() != partition_field_count
        {
            return plan_err!(
                "Iceberg commit conflict: found conflicting {kind} file '{}' with incomparable partition spec {} (snapshot {snapshot_id})",
                file.file_path,
                file.partition_spec_id
            );
        }
        let Some(partition_type) = partition_type.as_ref() else {
            return Ok(());
        };
        let key = canonical_partition_key(file, partition_type)?;
        if touched_partitions.contains(&key) {
            return plan_err!(
                "Iceberg commit conflict: found conflicting {kind} file '{}' matching overwritten partition {:?} (snapshot {snapshot_id})",
                file.file_path,
                file.partition
            );
        }
        Ok(())
    })
    .await
}

/// Validate that no intervening snapshot since `starting_snapshot_id` added or deleted data files
/// or added delete files matching a static predicate overwrite (`OverwriteIf`).
pub(crate) async fn validate_predicate_overwrite(
    store_ctx: &StoreContext,
    table_meta: &TableMetadata,
    target: &crate::wap::SnapshotCommitTarget,
    starting_snapshot_id: Option<i64>,
    overwrite_filter: &OverwriteFilter,
    default_spec: &PartitionSpec,
    schema: &IcebergSchema,
) -> Result<()> {
    let intervening = snapshots_since(table_meta, target, starting_snapshot_id)?;
    if intervening.is_empty() {
        return Ok(());
    }
    let identity_fields = identity_partition_fields(default_spec);
    let default_spec_id = default_spec.spec_id();
    let partition_field_count = default_spec.fields().len();

    validate_intervening_snapshots(store_ctx, &intervening, |file, kind, snapshot_id| {
        if file.partition_spec_id != default_spec_id
            || file.partition.len() != partition_field_count
        {
            return plan_err!(
                "Iceberg commit conflict: found conflicting {kind} file '{}' with incomparable partition spec {} (snapshot {snapshot_id})",
                file.file_path,
                file.partition_spec_id
            );
        }
        if overwrite_filter.matches_file(file, schema, default_spec, &identity_fields)? {
            return plan_err!(
                "Iceberg commit conflict: found conflicting {kind} file '{}' matching overwrite predicate (snapshot {snapshot_id})",
                file.file_path
            );
        }
        Ok(())
    })
    .await
}

async fn validate_intervening_snapshots<F>(
    store_ctx: &StoreContext,
    intervening: &[&Snapshot],
    mut check_file: F,
) -> Result<()>
where
    F: FnMut(&DataFile, &'static str, i64) -> Result<()>,
{
    for snapshot in intervening {
        let operation = &snapshot.summary().operation;
        let check_added_data = matches!(operation, Operation::Append | Operation::Overwrite);
        let check_deleted_data = matches!(
            operation,
            Operation::Overwrite | Operation::Replace | Operation::Delete
        );
        let check_added_deletes = matches!(
            operation,
            Operation::Overwrite | Operation::Delete | Operation::Replace
        );
        if !check_added_data && !check_deleted_data && !check_added_deletes {
            continue;
        }

        if snapshot.manifest_list().is_empty() && snapshot.manifests().is_none() {
            continue;
        }
        let manifest_list = load_snapshot_manifest_list(store_ctx, snapshot).await?;
        for manifest_file in manifest_list.into_entries() {
            if manifest_file.added_snapshot_id != snapshot.snapshot_id {
                continue;
            }
            match manifest_file.content {
                ManifestContentType::Data if check_added_data || check_deleted_data => {
                    let manifest = load_manifest(store_ctx, &manifest_file.manifest_path).await?;
                    let format_version = manifest.metadata.format_version;
                    let mut entries: Vec<_> = manifest
                        .entries
                        .into_iter()
                        .map(Arc::unwrap_or_clone)
                        .collect();
                    inherit_manifest_entries(&manifest_file, format_version, &mut entries)?;
                    for entry in &entries {
                        if entry.snapshot_id != Some(snapshot.snapshot_id) {
                            continue;
                        }
                        match entry.status {
                            ManifestStatus::Added if check_added_data => {
                                check_file(&entry.data_file, "added data", snapshot.snapshot_id)?;
                            }
                            ManifestStatus::Deleted if check_deleted_data => {
                                check_file(&entry.data_file, "deleted data", snapshot.snapshot_id)?;
                            }
                            _ => {}
                        }
                    }
                }
                ManifestContentType::Deletes if check_added_deletes => {
                    let manifest = load_manifest(store_ctx, &manifest_file.manifest_path).await?;
                    let format_version = manifest.metadata.format_version;
                    let mut entries: Vec<_> = manifest
                        .entries
                        .into_iter()
                        .map(Arc::unwrap_or_clone)
                        .collect();
                    inherit_manifest_entries(&manifest_file, format_version, &mut entries)?;
                    for entry in &entries {
                        if entry.snapshot_id != Some(snapshot.snapshot_id) {
                            continue;
                        }
                        if entry.status == ManifestStatus::Added {
                            check_file(&entry.data_file, "added delete", snapshot.snapshot_id)?;
                        }
                    }
                }
                _ => {}
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal as PhysLiteral};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::SessionContext;
    use datafusion_expr::Operator;
    use futures::TryStreamExt;
    use object_store::ObjectStore;
    use sail_catalog::manager::{CatalogManager, CatalogManagerOptions};
    use sail_catalog::provider::{CatalogProvider, CreateTableMode, CreateTableOptions, Namespace};
    use sail_catalog_memory::MemoryCatalogProvider;
    use sail_common_datafusion::catalog::{
        CatalogProviderId, CatalogTableIdentity, CommitAuthority, LakehouseAuthority,
        LakehouseExecutionContext, LakehouseFormat, LakehouseOperation, MetadataPointerAuthority,
        ScanAuthority,
    };
    use url::Url;

    use super::*;
    use crate::operations::SnapshotUpdateKind;
    use crate::operations::bootstrap::{NewTableMetadataStyle, bootstrap_empty_table_metadata};
    use crate::physical_plan::IcebergCommitExec;
    use crate::physical_plan::action_schema::{
        CommitMeta, encode_add_data_files, encode_commit_meta, encode_delete_data_files,
        iceberg_action_schema,
    };
    use crate::spec::types::values::PrimitiveLiteral;
    use crate::spec::types::{NestedField, PrimitiveType};
    use crate::spec::{DataContentType, DataFileFormat, Schema as IcebergSchema};
    use crate::table::files::collect_live_files;
    use crate::table::metadata_loader::{find_latest_metadata_file, load_metadata_file_bytes};

    fn test_schema() -> IcebergSchema {
        IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields([
                Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "part",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .expect("schema")
    }

    fn partitioned_spec() -> PartitionSpec {
        PartitionSpec::builder()
            .with_spec_id(0)
            .add_field(2, "part", Transform::Identity)
            .build()
    }

    fn void_partitioned_spec() -> PartitionSpec {
        PartitionSpec::builder()
            .with_spec_id(0)
            .add_field(2, "part", Transform::Void)
            .build()
    }

    fn make_data_file(
        table_url: &Url,
        name: &str,
        part: Option<&str>,
        spec_id: i32,
        include_partition: bool,
    ) -> DataFile {
        DataFile {
            content: DataContentType::Data,
            file_path: format!("{table_url}data/{name}"),
            file_format: DataFileFormat::Parquet,
            partition: if include_partition {
                vec![part.map(|v| Literal::Primitive(PrimitiveLiteral::String(v.to_string())))]
            } else {
                vec![]
            },
            record_count: 10,
            file_size_in_bytes: 128,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: Vec::new(),
            equality_ids: Vec::new(),
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: spec_id,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        }
    }

    fn make_position_delete_file(table_url: &Url, name: &str, part: Option<&str>) -> DataFile {
        let mut df = make_data_file(table_url, name, part, 0, true);
        df.content = DataContentType::PositionDeletes;
        df.record_count = 1;
        df
    }

    fn make_part_eq_filter(value: &str) -> OverwriteFilter {
        let probe_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("part", DataType::Utf8, true),
        ]));
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("part", 1)),
            Operator::Eq,
            Arc::new(PhysLiteral::new(ScalarValue::Utf8(Some(value.to_string())))),
        ));
        OverwriteFilter::new(predicate, probe_schema)
    }

    async fn setup_table(
        name: &str,
        spec: PartitionSpec,
        extra_props: Vec<(String, String)>,
    ) -> (Url, Arc<object_store::memory::InMemory>, SessionContext) {
        let table_url = Url::parse(&format!("memory://bucket/{name}/")).expect("table URL");
        let memory = Arc::new(object_store::memory::InMemory::new());
        let store: Arc<dyn ObjectStore> = memory.clone();
        let store_ctx = StoreContext::new(store, &table_url).expect("store context");
        let mut props = vec![
            ("format-version".to_string(), "2".to_string()),
            (COMMIT_MIN_RETRY_WAIT_MS.to_string(), "5".to_string()),
            (COMMIT_MAX_RETRY_WAIT_MS.to_string(), "50".to_string()),
        ];
        props.extend(extra_props);
        bootstrap_empty_table_metadata(
            &table_url,
            &store_ctx,
            test_schema(),
            spec,
            &props,
            NewTableMetadataStyle::Hadoop,
        )
        .await
        .expect("bootstrap empty table");
        let ctx = SessionContext::new();
        ctx.runtime_env().register_object_store(
            &Url::parse("memory://bucket/").expect("store URL"),
            memory.clone(),
        );
        (table_url, memory, ctx)
    }

    async fn load_latest_meta(
        memory: &Arc<object_store::memory::InMemory>,
        table_url: &Url,
    ) -> TableMetadata {
        let store: Arc<dyn ObjectStore> = memory.clone();
        let path = find_latest_metadata_file(&store, table_url)
            .await
            .expect("latest metadata");
        let bytes = load_metadata_file_bytes(&store, &path)
            .await
            .expect("metadata bytes");
        TableMetadata::from_json(&bytes).expect("parse metadata")
    }

    async fn live_data_paths(
        memory: &Arc<object_store::memory::InMemory>,
        table_url: &Url,
    ) -> Vec<String> {
        let store: Arc<dyn ObjectStore> = memory.clone();
        let store_ctx = StoreContext::new(store, table_url).expect("store context");
        let meta = load_latest_meta(memory, table_url).await;
        let mut files: Vec<String> = collect_live_files(&store_ctx, &meta, 1, |f| {
            Ok((f.content == DataContentType::Data).then_some(f.file_path))
        })
        .await
        .expect("live files");
        files.sort();
        files
    }

    #[expect(clippy::too_many_arguments)]
    async fn run_commit(
        ctx: &SessionContext,
        table_url: &Url,
        kind: SnapshotUpdateKind,
        data_files: Vec<DataFile>,
        delete_files: Vec<DataFile>,
        removed_paths: Vec<String>,
        expected_snapshot_id: Option<Option<i64>>,
        dynamic_overwrite: bool,
        overwrite_filter: Option<OverwriteFilter>,
        lakehouse_table: Option<LakehouseExecutionContext>,
    ) -> Result<()> {
        let action_schema = iceberg_action_schema()?;
        let mut batches = Vec::new();
        if !data_files.is_empty() {
            batches.push(encode_add_data_files(data_files)?);
        }
        if !delete_files.is_empty() {
            batches.push(encode_delete_data_files(delete_files)?);
        }
        batches.push(encode_commit_meta(CommitMeta {
            table_uri: table_url.to_string(),
            row_count: 10,
            lakehouse_table: lakehouse_table.clone(),
            ..Default::default()
        })?);
        let input = MemorySourceConfig::try_new_exec(&[batches], action_schema, None)?;
        let commit = IcebergCommitExec::new(input, table_url.clone(), lakehouse_table, kind)
            .with_expected_snapshot_id(expected_snapshot_id)
            .with_removed_data_file_paths(removed_paths)
            .with_dynamic_partition_overwrite(dynamic_overwrite)
            .with_overwrite_filter(overwrite_filter);
        let _ = commit
            .execute(0, ctx.task_ctx())?
            .try_collect::<Vec<_>>()
            .await?;
        Ok(())
    }

    #[test]
    fn retry_policy_parses_table_properties() {
        let defaults = CommitRetryPolicy::from_properties(&HashMap::new());
        assert_eq!(defaults.num_retries, DEFAULT_COMMIT_NUM_RETRIES);
        assert_eq!(defaults.max_attempts(), DEFAULT_COMMIT_NUM_RETRIES + 1);
        assert_eq!(defaults.min_wait_ms, DEFAULT_COMMIT_MIN_RETRY_WAIT_MS);
        assert_eq!(defaults.max_wait_ms, DEFAULT_COMMIT_MAX_RETRY_WAIT_MS);
        assert_eq!(
            defaults.total_timeout_ms,
            DEFAULT_COMMIT_TOTAL_RETRY_TIME_MS
        );

        let custom = CommitRetryPolicy::from_properties(&HashMap::from([
            (COMMIT_NUM_RETRIES.to_string(), "12".to_string()),
            (COMMIT_MIN_RETRY_WAIT_MS.to_string(), "25".to_string()),
            (COMMIT_MAX_RETRY_WAIT_MS.to_string(), "500".to_string()),
            (COMMIT_TOTAL_RETRY_TIME_MS.to_string(), "5000".to_string()),
        ]));
        assert_eq!(custom.num_retries, 12);
        assert_eq!(custom.max_attempts(), 13);
        assert_eq!(custom.min_wait_ms, 25);
        assert_eq!(custom.max_wait_ms, 500);
        assert_eq!(custom.total_timeout_ms, 5000);
        for attempt in 1..=10 {
            assert!(custom.backoff_duration(attempt) <= Duration::from_millis(500));
        }
    }

    #[test]
    fn retry_policy_zero_wait_returns_zero_duration() {
        let policy = CommitRetryPolicy {
            num_retries: 3,
            min_wait_ms: 0,
            max_wait_ms: 0,
            total_timeout_ms: 1000,
        };
        assert_eq!(policy.backoff_duration(1), Duration::ZERO);
        assert_eq!(policy.backoff_duration(5), Duration::ZERO);
    }

    #[tokio::test]
    async fn retry_policy_bounds_backoff_by_remaining_timeout_and_stops_when_expired() {
        let policy = CommitRetryPolicy {
            num_retries: 5,
            min_wait_ms: 5_000,
            max_wait_ms: 5_000,
            total_timeout_ms: 40,
        };
        let started = Instant::now();
        // Even if backoff is large, wait_for_retry must not sleep past total_timeout_ms
        // and must return false once the budget is exhausted.
        let mut allowed = true;
        for attempt in 1..=policy.num_retries {
            if !policy.wait_for_retry(attempt, started).await {
                allowed = false;
                break;
            }
        }
        assert!(!allowed, "retry must stop once total_timeout_ms expires");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "sleep was not bounded by remaining timeout: {:?}",
            started.elapsed()
        );

        // Zero timeout immediately denies retry without sleeping.
        let expired = CommitRetryPolicy {
            num_retries: 5,
            min_wait_ms: 1_000,
            max_wait_ms: 1_000,
            total_timeout_ms: 0,
        };
        let now = Instant::now();
        assert!(!expired.wait_for_retry(1, now).await);
        assert!(now.elapsed() < Duration::from_millis(100));
    }

    #[tokio::test]
    async fn dynamic_overwrite_disjoint_partitions_rebases_and_same_partition_conflicts() {
        let (url, memory, ctx) = setup_table("dyn_disjoint", partitioned_spec(), vec![]).await;
        // Seed p1 and p2
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![
                make_data_file(&url, "seed-p1.parquet", Some("p1"), 0, true),
                make_data_file(&url, "seed-p2.parquet", Some("p2"), 0, true),
            ],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed append");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Writer A overwrites p1 from base_snap
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "a-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect("writer A p1");
        let snap_after_a = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Writer B overwrites p2 from stale base_snap -> must succeed and rebase onto snap_after_a
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "b-p2.parquet", Some("p2"), 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect("writer B p2 must rebase");
        let meta_after_b = load_latest_meta(&memory, &url).await;
        assert_eq!(
            meta_after_b
                .current_snapshot()
                .expect("snap B")
                .parent_snapshot_id,
            snap_after_a
        );
        assert_eq!(
            live_data_paths(&memory, &url).await,
            vec![
                format!("{url}data/a-p1.parquet"),
                format!("{url}data/b-p2.parquet"),
            ]
        );

        // Writer C overwrites p1 from stale base_snap -> must fail with conflict
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "c-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect_err("writer C p1 must conflict");
        assert!(err.to_string().contains("conflict"), "got: {err}");
    }

    #[tokio::test]
    async fn dynamic_overwrite_concurrent_append_conflict_and_disjoint() {
        let (url, memory, ctx) = setup_table("dyn_vs_append", partitioned_spec(), vec![]).await;
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![make_data_file(&url, "seed-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Concurrent append to p2
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![make_data_file(
                &url,
                "append-p2.parquet",
                Some("p2"),
                0,
                true,
            )],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("append p2");

        // Dynamic overwrite of p1 from base_snap -> disjoint from append p2 -> succeeds!
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "ow-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect("dynamic overwrite p1 succeeds against append p2");

        // Dynamic overwrite of p2 from base_snap -> conflicts with append p2!
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "ow-p2.parquet", Some("p2"), 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect_err("dynamic overwrite p2 must conflict with append p2");
        assert!(err.to_string().contains("conflict"), "got: {err}");
    }

    #[tokio::test]
    async fn dynamic_overwrite_concurrent_delete_conflict_and_disjoint() {
        let (url, memory, ctx) = setup_table("dyn_vs_delete", partitioned_spec(), vec![]).await;
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![
                make_data_file(&url, "seed-p1.parquet", Some("p1"), 0, true),
                make_data_file(&url, "seed-p2.parquet", Some("p2"), 0, true),
            ],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Concurrent CoW delete of p1's data file
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::RowLevelRewrite,
            vec![],
            vec![],
            vec![format!("{url}data/seed-p1.parquet")],
            Some(base_snap),
            false,
            None,
            None,
        )
        .await
        .expect("delete p1");

        // Dynamic overwrite of p2 from base_snap -> disjoint -> succeeds!
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "ow-p2.parquet", Some("p2"), 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect("dynamic overwrite p2 succeeds against delete p1");

        // Dynamic overwrite of p1 from base_snap -> conflicts with deleted data file in p1!
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "ow-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect_err("dynamic overwrite p1 must conflict with delete p1");
        assert!(err.to_string().contains("conflict"), "got: {err}");

        // Also validate position delete file addition on p2 conflicts with dynamic overwrite of p2
        let snap_before_mor = load_latest_meta(&memory, &url).await.current_snapshot_id;
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::RowDelta,
            vec![],
            vec![make_position_delete_file(
                &url,
                "del-p2.parquet",
                Some("p2"),
            )],
            vec![],
            Some(snap_before_mor),
            false,
            None,
            None,
        )
        .await
        .expect("mor delete p2");
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "ow2-p2.parquet", Some("p2"), 0, true)],
            vec![],
            vec![],
            Some(snap_before_mor),
            true,
            None,
            None,
        )
        .await
        .expect_err("dynamic overwrite p2 must conflict with mor delete p2");
        assert!(err.to_string().contains("added delete"), "got: {err}");
    }

    #[tokio::test]
    async fn dynamic_overwrite_unpartitioned_and_void_spec_always_conflict() {
        for (name, spec, include_part) in [
            ("unpart", PartitionSpec::unpartitioned_spec(), false),
            ("void_spec", void_partitioned_spec(), true),
        ] {
            let (url, memory, ctx) = setup_table(name, spec, vec![]).await;
            run_commit(
                &ctx,
                &url,
                SnapshotUpdateKind::FastAppend,
                vec![make_data_file(&url, "seed.parquet", None, 0, include_part)],
                vec![],
                vec![],
                None,
                false,
                None,
                None,
            )
            .await
            .expect("seed");
            let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

            // Concurrent append
            run_commit(
                &ctx,
                &url,
                SnapshotUpdateKind::FastAppend,
                vec![make_data_file(
                    &url,
                    "concurrent.parquet",
                    None,
                    0,
                    include_part,
                )],
                vec![],
                vec![],
                None,
                false,
                None,
                None,
            )
            .await
            .expect("concurrent append");

            // Dynamic overwrite from base_snap must conflict on unpartitioned / void-spec table
            let err = run_commit(
                &ctx,
                &url,
                SnapshotUpdateKind::CopyOnWrite,
                vec![make_data_file(&url, "ow.parquet", None, 0, include_part)],
                vec![],
                vec![],
                Some(base_snap),
                true,
                None,
                None,
            )
            .await
            .expect_err("unpartitioned dynamic overwrite must conflict");
            assert!(err.to_string().contains("unpartitioned"), "got: {err}");
        }
    }

    #[tokio::test]
    async fn dynamic_overwrite_null_partition_validation() {
        let (url, memory, ctx) = setup_table("dyn_null_part", partitioned_spec(), vec![]).await;
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![make_data_file(&url, "seed.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Concurrent write to NULL partition
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "a-null.parquet", None, 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect("write null partition");

        // Dynamic overwrite of p2 from base_snap -> disjoint from NULL -> succeeds!
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "b-p2.parquet", Some("p2"), 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect("non-null partition succeeds");

        // Dynamic overwrite of NULL partition from base_snap -> conflicts!
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "c-null.parquet", None, 0, true)],
            vec![],
            vec![],
            Some(base_snap),
            true,
            None,
            None,
        )
        .await
        .expect_err("null partition must conflict with null partition");
        assert!(err.to_string().contains("conflict"), "got: {err}");
    }

    #[tokio::test]
    async fn dynamic_overwrite_from_empty_table_and_broken_ancestry() {
        let (url, memory, ctx) = setup_table("dyn_empty", partitioned_spec(), vec![]).await;

        // Both writers start from empty table (starting_snapshot_id = None)
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "a-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            Some(None),
            true,
            None,
            None,
        )
        .await
        .expect("first writer p1");

        // Second writer from empty table to p2 -> succeeds!
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "b-p2.parquet", Some("p2"), 0, true)],
            vec![],
            vec![],
            Some(None),
            true,
            None,
            None,
        )
        .await
        .expect("second writer p2");

        // Third writer from empty table to p1 -> conflicts!
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "c-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![],
            Some(None),
            true,
            None,
            None,
        )
        .await
        .expect_err("third writer p1 must conflict");
        assert!(err.to_string().contains("conflict"), "got: {err}");

        // Broken ancestry (non-existent starting snapshot ID) -> fails!
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "d-p3.parquet", Some("p3"), 0, true)],
            vec![],
            vec![],
            Some(Some(999_999)),
            true,
            None,
            None,
        )
        .await
        .expect_err("broken ancestry must fail");
        assert!(
            err.to_string().contains("cannot determine history"),
            "got: {err}"
        );
        assert_eq!(live_data_paths(&memory, &url).await.len(), 2);
    }

    #[tokio::test]
    async fn predicate_overwrite_disjoint_succeeds_and_same_partition_conflicts() {
        let (url, memory, ctx) = setup_table("pred_ow", partitioned_spec(), vec![]).await;
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::FastAppend,
            vec![
                make_data_file(&url, "seed-p1.parquet", Some("p1"), 0, true),
                make_data_file(&url, "seed-p2.parquet", Some("p2"), 0, true),
            ],
            vec![],
            vec![],
            None,
            false,
            None,
            None,
        )
        .await
        .expect("seed");
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;

        // Writer A overwrites part='p1'
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "a-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![format!("{url}data/seed-p1.parquet")],
            Some(base_snap),
            false,
            Some(make_part_eq_filter("p1")),
            None,
        )
        .await
        .expect("writer A part=p1");

        // Writer B overwrites part='p2' from stale base_snap -> succeeds!
        run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "b-p2.parquet", Some("p2"), 0, true)],
            vec![],
            vec![format!("{url}data/seed-p2.parquet")],
            Some(base_snap),
            false,
            Some(make_part_eq_filter("p2")),
            None,
        )
        .await
        .expect("writer B part=p2");
        assert_eq!(
            live_data_paths(&memory, &url).await,
            vec![
                format!("{url}data/a-p1.parquet"),
                format!("{url}data/b-p2.parquet"),
            ]
        );

        // Writer C overwrites part='p1' from stale base_snap -> conflicts!
        let err = run_commit(
            &ctx,
            &url,
            SnapshotUpdateKind::CopyOnWrite,
            vec![make_data_file(&url, "c-p1.parquet", Some("p1"), 0, true)],
            vec![],
            vec![format!("{url}data/seed-p1.parquet")],
            Some(base_snap),
            false,
            Some(make_part_eq_filter("p1")),
            None,
        )
        .await
        .expect_err("writer C part=p1 must conflict");
        assert!(err.to_string().contains("conflict"), "got: {err}");
    }

    #[tokio::test]
    async fn concurrent_eight_writers_dynamic_overwrite_filesystem_all_succeed() {
        let (url, memory, ctx) = setup_table("concurrent_fs_8", partitioned_spec(), vec![]).await;
        let base_snap = load_latest_meta(&memory, &url).await.current_snapshot_id;
        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let mut handles = Vec::new();
        for i in 0..8 {
            let ctx = ctx.clone();
            let url = url.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                let part = format!("p{i}");
                barrier.wait().await;
                run_commit(
                    &ctx,
                    &url,
                    SnapshotUpdateKind::CopyOnWrite,
                    vec![make_data_file(
                        &url,
                        &format!("w-{i}.parquet"),
                        Some(&part),
                        0,
                        true,
                    )],
                    vec![],
                    vec![],
                    Some(base_snap),
                    true,
                    None,
                    None,
                )
                .await
            }));
        }
        for handle in handles {
            handle.await.expect("join").expect("concurrent fs commit");
        }
        let paths = live_data_paths(&memory, &url).await;
        assert_eq!(paths.len(), 8, "all 8 partitions must be live: {paths:?}");
    }

    #[tokio::test]
    async fn concurrent_eight_writers_dynamic_overwrite_memory_cas_catalog_all_succeed() {
        let table_url = Url::parse("memory://bucket/concurrent_cas_8/").expect("table URL");
        let memory = Arc::new(object_store::memory::InMemory::new());
        let store: Arc<dyn ObjectStore> = memory.clone();
        let store_ctx = StoreContext::new(store.clone(), &table_url).expect("store context");
        let props = vec![
            ("format-version".to_string(), "2".to_string()),
            (COMMIT_MIN_RETRY_WAIT_MS.to_string(), "5".to_string()),
            (COMMIT_MAX_RETRY_WAIT_MS.to_string(), "50".to_string()),
        ];
        let bootstrap = bootstrap_empty_table_metadata(
            &table_url,
            &store_ctx,
            test_schema(),
            partitioned_spec(),
            &props,
            NewTableMetadataStyle::Uuid,
        )
        .await
        .expect("bootstrap uuid table");
        let initial_location = table_url
            .join(&bootstrap.metadata_file)
            .expect("metadata url")
            .to_string();

        let default_ns = Namespace::try_from(vec!["default".to_string()]).expect("namespace");
        let catalog = Arc::new(MemoryCatalogProvider::new(
            "mem".to_string(),
            default_ns.clone(),
            None,
        ));
        catalog
            .create_table(
                &default_ns,
                "events",
                CreateTableOptions {
                    columns: vec![],
                    comment: None,
                    constraints: vec![],
                    location: Some(table_url.to_string()),
                    format: "iceberg".to_string(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    cluster_by: None,
                    mode: CreateTableMode::default(),
                    is_external: false,
                    iceberg_display: None,
                    is_write_precondition: false,
                    properties: vec![
                        ("table_type".to_string(), "ICEBERG".to_string()),
                        ("metadata_location".to_string(), initial_location.clone()),
                    ],
                },
            )
            .await
            .expect("create catalog table");
        let manager = Arc::new(
            CatalogManager::try_new(CatalogManagerOptions {
                catalogs: HashMap::from([("mem".to_string(), catalog.clone() as _)]),
                default_catalog: "mem".to_string(),
                default_database: vec!["default".to_string()],
                global_temporary_database: vec!["global_temp".to_string()],
            })
            .expect("catalog manager"),
        );

        let ctx = SessionContext::new();
        ctx.runtime_env().register_object_store(
            &Url::parse("memory://bucket/").expect("store URL"),
            memory.clone(),
        );
        ctx.state_ref()
            .write()
            .config_mut()
            .set_extension(manager.clone());

        let mut lakehouse = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("mem".to_string()),
            vec![
                "mem".to_string(),
                "default".to_string(),
                "events".to_string(),
            ],
            CatalogTableIdentity {
                table_id: Some("events".to_string()),
                table_uri: Some(table_url.to_string()),
            },
            LakehouseOperation::Write,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::PathManaged,
            ScanAuthority::ClientLakeSource,
        );
        lakehouse.pointer = MetadataPointerAuthority::CatalogPropertyCas;
        lakehouse.commit = CommitAuthority::IcebergMetadataLocationCas;

        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let mut handles = Vec::new();
        for i in 0..8 {
            let ctx = ctx.clone();
            let table_url = table_url.clone();
            let lakehouse = lakehouse.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                let part = format!("p{i}");
                barrier.wait().await;
                run_commit(
                    &ctx,
                    &table_url,
                    SnapshotUpdateKind::CopyOnWrite,
                    vec![make_data_file(
                        &table_url,
                        &format!("cas-{i}.parquet"),
                        Some(&part),
                        0,
                        true,
                    )],
                    vec![],
                    vec![],
                    Some(None),
                    true,
                    None,
                    Some(lakehouse),
                )
                .await
            }));
        }
        for handle in handles {
            handle.await.expect("join").expect("concurrent cas commit");
        }

        // Verify the catalog pointer points to the final metadata containing all 8 partitions
        let status = manager
            .get_table(&["mem", "default", "events"])
            .await
            .expect("get table");
        let final_loc = match status.kind {
            sail_common_datafusion::catalog::TableKind::Table { properties, .. } => {
                crate::lake_source::metadata_location_from_properties(&properties)
            }
            _ => None,
        }
        .expect("metadata_location");
        let path =
            crate::table::metadata_loader::metadata_location_to_object_path_string(&final_loc)
                .expect("object path");
        let bytes = load_metadata_file_bytes(&store, &path)
            .await
            .expect("final metadata bytes");
        let final_meta = TableMetadata::from_json(&bytes).expect("final metadata");
        let files: Vec<String> = collect_live_files(&store_ctx, &final_meta, 1, |f| {
            Ok((f.content == DataContentType::Data).then_some(f.file_path))
        })
        .await
        .expect("live files");
        assert_eq!(
            files.len(),
            8,
            "all 8 CAS partitions must be live: {files:?}"
        );
    }
}
