// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, Fields, Schema, SchemaRef, TimeUnit,
};
use datafusion::catalog::Session;
use datafusion::common::{JoinType, NullEquality, Result, ScalarValue, plan_err};
use datafusion::datasource::source::DataSourceExec;
use datafusion::logical_expr::TableSource;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::union::UnionExec;
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStoreExt;
use sail_common_datafusion::schema_evolution::FIELD_ALIASES_METADATA_KEY;

use crate::datasource::scan::{
    FileScanParams, TableStatsMode, build_file_scan_config, file_scan_projection_for_schema,
};
use crate::datasource::{
    COMMIT_TIMESTAMP_COLUMN, COMMIT_VERSION_COLUMN, DeltaScanConfig, df_logical_schema,
};
use crate::delta_log::{
    LogStoreRef, get_actions, list_delta_log_entries_from, non_ict_timestamps,
    resolve_commit_timestamp_from_actions, resolve_effective_protocol_and_metadata,
    version_uses_in_commit_timestamps,
};
use crate::options::r#gen::DeltaReadOptions;
use crate::physical::scan_planner::{align_delta_scan_output, build_eager_adds_input};
use crate::physical_plan::DeltaScanByAddsExec;
use crate::schema::{get_physical_schema, make_physical_arrow_schema};
use crate::spec::{Action, Add, ColumnMappingMode, Metadata, Remove, StructType, commit_path};
use crate::table::{DeltaSnapshot, DeltaTable, parse_timestamp_as_of};

pub(crate) const CHANGE_TYPE_COLUMN: &str = "_change_type";

pub(crate) fn enabled(metadata: &Metadata) -> bool {
    metadata
        .configuration()
        .get("delta.enableChangeDataFeed")
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

fn contains_changes(actions: &[Action]) -> bool {
    actions.iter().any(|action| match action {
        Action::Cdc(_) => true,
        Action::Add(add) => add.data_change,
        Action::Remove(remove) => remove.data_change,
        _ => false,
    })
}

/// A layout change can affect older CDF reads even when the destination is
/// now empty. Only inspect history for a potentially incompatible change.
/// Returns `(size, required)` where `required` is `true` for active files
/// (including files being removed by the current refresh) and `false` for
/// historical removed or CDC files that may already have been vacuumed.
pub(crate) async fn files_with_dropped_columns<'a>(
    table: &DeltaTable,
    deletes: Option<impl Iterator<Item = &'a Add>>,
    validate_layout: impl Fn() -> Result<()>,
) -> Result<HashMap<String, (Option<i64>, bool)>> {
    if deletes.is_some() {
        validate_layout()?;
    }
    let mut files = HashMap::new();
    let mut dropped = false;
    let snapshot = table.snapshot()?;
    let active_paths: HashSet<&str> = snapshot
        .adds()
        .iter()
        .map(|add| add.path.as_str())
        .collect();
    let log_store = table.log_store();
    let mut versions = list_delta_log_entries_from(log_store.object_store(None), 0)
        .await?
        .iter()
        .filter_map(|entry| crate::delta_log::parse_commit_version_from_location(&entry.location))
        .filter(|version| *version <= snapshot.version())
        .collect::<Vec<_>>();
    versions.sort_unstable();
    // If cleanup removed the metadata that governed the earliest retained
    // files, conservatively protect those changes as well.
    let mut active = true;
    let mut previous = None;
    let buffer_size = snapshot.load_config().log_buffer_size.max(1);
    let mut commits = futures::stream::iter(versions)
        .map(|version| {
            let log_store = log_store.clone();
            async move {
                let bytes = log_store.read_commit_entry(version).await?;
                Ok::<_, datafusion_common::DataFusionError>((version, bytes))
            }
        })
        .buffered(buffer_size);
    while let Some((version, bytes)) = commits.try_next().await? {
        let Some(bytes) = bytes else {
            continue;
        };
        if version != 0 && previous != Some(version - 1) {
            active = true;
            dropped = true;
        }
        previous = Some(version);
        let actions = get_actions(version, &bytes)?;
        for action in &actions {
            if let Action::Metadata(metadata) = action {
                active = enabled(metadata);
                // A later clone can fill a gap with a different physical name.
                // That does not make the earlier files safe to reinterpret.
                if !dropped {
                    dropped = crate::schema::mapping::may_have_dropped_columns(metadata)?;
                }
            }
        }
        if !active || !contains_changes(&actions) {
            continue;
        }
        validate_layout()?;
        if dropped {
            // As in a CDF scan, explicit CDC files supersede inferred changes.
            let cdc = actions
                .iter()
                .any(|action| matches!(action, Action::Cdc(_)));
            for action in actions {
                let (path, size) = match action {
                    Action::Cdc(file) => (file.path, Some(file.size)),
                    Action::Add(add) if !cdc && add.data_change => (add.path, Some(add.size)),
                    Action::Remove(remove) if !cdc && remove.data_change => {
                        (remove.path, remove.size)
                    }
                    _ => continue,
                };
                let required = active_paths.contains(path.as_str());
                files
                    .entry(path)
                    .and_modify(|(_, req)| *req |= required)
                    .or_insert((size, required));
            }
        }
    }
    if let Some(deletes) = deletes
        && (dropped || crate::schema::mapping::may_have_dropped_columns(snapshot.metadata())?)
    {
        files.extend(deletes.map(|add| (add.path.clone(), (Some(add.size), true))));
    }
    Ok(files)
}

pub(crate) fn validate_schema(schema: &Schema) -> Result<()> {
    for field in schema.fields() {
        if [
            CHANGE_TYPE_COLUMN,
            COMMIT_VERSION_COLUMN,
            COMMIT_TIMESTAMP_COLUMN,
        ]
        .iter()
        .any(|name| field.name().eq_ignore_ascii_case(name))
        {
            return plan_err!("Change data feed reserves column {}", field.name());
        }
    }
    Ok(())
}

fn feed_schema(schema: &Schema) -> SchemaRef {
    let mut fields = schema
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    fields.extend([
        Field::new(CHANGE_TYPE_COLUMN, DataType::Utf8, true),
        Field::new(COMMIT_VERSION_COLUMN, DataType::Int64, true),
        Field::new(
            COMMIT_TIMESTAMP_COLUMN,
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
    ]);
    Arc::new(Schema::new(fields))
}

#[derive(Debug)]
struct ChangeFiles {
    snapshot: Arc<DeltaSnapshot>,
    files: Vec<Add>,
    exclude: Option<Add>,
    change_type: Option<&'static str>,
    timestamp: i64,
}

pub(crate) struct ChangeDataFeedSource {
    snapshot: Arc<DeltaSnapshot>,
    log_store: LogStoreRef,
    schema: SchemaRef,
    changes: Vec<ChangeFiles>,
}

impl std::fmt::Debug for ChangeDataFeedSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChangeDataFeedSource")
            .field("snapshot_version", &self.snapshot.version())
            .field("file_groups", &self.changes.len())
            .finish()
    }
}

impl TableSource for ChangeDataFeedSource {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

impl ChangeDataFeedSource {
    pub(crate) async fn try_new(
        snapshot: Arc<DeltaSnapshot>,
        log_store: LogStoreRef,
        options: &DeltaReadOptions,
    ) -> Result<Self> {
        if options.version_as_of.is_some() || options.timestamp_as_of.is_some() {
            return plan_err!("Change data feed cannot be combined with time travel options");
        }
        if options.starting_version.is_some() && options.starting_timestamp.is_some() {
            return plan_err!("Specify only one of startingVersion and startingTimestamp");
        }
        if options.ending_version.is_some() && options.ending_timestamp.is_some() {
            return plan_err!("Specify only one of endingVersion and endingTimestamp");
        }
        let starting_timestamp = options
            .starting_timestamp
            .as_deref()
            .map(parse_timestamp_as_of)
            .transpose()?;
        let ending_timestamp = options
            .ending_timestamp
            .as_deref()
            .map(parse_timestamp_as_of)
            .transpose()?;
        if let (Some(start), Some(end)) = (starting_timestamp, ending_timestamp)
            && start > end
        {
            return plan_err!(
                "Invalid change data feed timestamp range: endingTimestamp precedes startingTimestamp"
            );
        }
        if options.starting_version.is_none() && starting_timestamp.is_none() {
            return plan_err!("Change data feed requires startingVersion or startingTimestamp");
        }
        validate_schema(snapshot.schema())?;
        let latest = snapshot.version();
        // Normalize version ranges with a 100-version lookback.
        // Timestamp bounds need the retained history before locating their versions.
        let (timestamp_start, timestamp_end) =
            if starting_timestamp.is_some() || ending_timestamp.is_some() {
                (0, latest)
            } else {
                (
                    options
                        .starting_version
                        .unwrap_or(0)
                        .saturating_sub(100)
                        .max(0),
                    options.ending_version.unwrap_or(latest).min(latest),
                )
            };
        let entries =
            list_delta_log_entries_from(log_store.object_store(None), timestamp_start).await?;
        let timestamps = non_ict_timestamps(
            &snapshot,
            &log_store,
            entries,
            timestamp_start..=timestamp_end,
        )
        .await?;
        let mut table = DeltaTable::new(log_store.clone(), snapshot.load_config().clone());
        table.load_version(latest).await?;
        let start = match (options.starting_version, starting_timestamp) {
            (Some(version), _) => version,
            (_, Some(timestamp)) => {
                timestamp_bound(
                    &table,
                    latest,
                    &timestamps,
                    timestamp.timestamp_millis(),
                    true,
                )
                .await?
            }
            _ => {
                return plan_err!("Change data feed requires startingVersion or startingTimestamp");
            }
        };
        let end = match (options.ending_version, ending_timestamp) {
            (Some(version), _) => version.min(latest),
            (_, Some(timestamp)) => {
                timestamp_bound(
                    &table,
                    latest,
                    &timestamps,
                    timestamp.timestamp_millis(),
                    false,
                )
                .await?
            }
            _ => latest,
        };
        let empty_range = starting_timestamp.is_some()
            && ending_timestamp.is_some()
            && end.checked_add(1) == Some(start);
        if start < 0 || end < 0 || (start > end && !empty_range) || start > latest {
            return plan_err!(
                "Invalid change data feed version range [{start}, {end}]; latest version is {latest}"
            );
        }
        if empty_range {
            return Ok(Self {
                schema: feed_schema(snapshot.schema()),
                snapshot,
                log_store,
                changes: Vec::new(),
            });
        }
        let snapshot = if snapshot.effective_column_mapping_mode() != ColumnMappingMode::None {
            table.load_version(end).await?;
            table.snapshot()?.clone()
        } else {
            snapshot
        };
        table.load_version(start).await?;
        let mut current = table.snapshot()?.clone();
        let mut changes = Vec::new();
        let store = log_store.object_store(None);
        for version in start..=end {
            let published_path = commit_path(version);
            let staged_path = snapshot
                .load_config()
                .catalog_managed_commits
                .as_ref()
                .and_then(|commits| commits.commit_path(version))
                .filter(|path| *path != published_path);
            let result = match staged_path {
                Some(path) => match store.get(&path).await {
                    Ok(result) => result,
                    Err(object_store::Error::NotFound { .. }) => {
                        store.get(&published_path).await.map_err(|error| {
                            datafusion::common::DataFusionError::Execution(format!(
                                "Cannot read change data feed commit {version}: {error}"
                            ))
                        })?
                    }
                    Err(error) => {
                        return Err(datafusion::common::DataFusionError::Execution(format!(
                            "Cannot read change data feed commit {version}: {error}"
                        )));
                    }
                },
                None => store.get(&published_path).await.map_err(|error| {
                    datafusion::common::DataFusionError::Execution(format!(
                        "Cannot read change data feed commit {version}: {error}"
                    ))
                })?,
            };
            let meta = result.meta.clone();
            let actions = get_actions(version, &result.bytes().await?)?;
            let mut timestamp = resolve_commit_timestamp_from_actions(
                version,
                &meta,
                Some(current.protocol()),
                Some(current.metadata()),
                &actions,
            )?;
            let (protocol, metadata) = resolve_effective_protocol_and_metadata(
                Some(current.protocol()),
                Some(current.metadata()),
                &actions,
            )
            .ok_or_else(|| {
                datafusion::common::DataFusionError::Plan("Missing Delta metadata".into())
            })?;
            if !version_uses_in_commit_timestamps(version, &protocol, &metadata)
                && let Some(normalized) = timestamps.get(&version)
            {
                timestamp = *normalized;
            }
            let previous = current;
            current = Arc::new(DeltaSnapshot::from_metadata_only_parts(
                log_store.as_ref(),
                snapshot.load_config().clone(),
                version,
                protocol,
                metadata,
                HashMap::new(),
                HashMap::new(),
                BTreeMap::new(),
            )?);
            if !enabled(current.metadata()) {
                return plan_err!("Change data feed is not enabled at version {version}");
            }
            current.verify_change_data_feed()?;
            current.ensure_data_read_supported()?;
            let has_changes = contains_changes(&actions);
            let check_metadata = version == start
                || actions
                    .iter()
                    .any(|action| matches!(action, Action::Metadata(_)));
            if !has_changes && !check_metadata {
                continue;
            }
            // Even a metadata-only rename followed by its inverse is a read boundary.
            // Required additions only matter when projecting actual historical rows.
            validate_cdf_schema(
                &current,
                &snapshot,
                CdfSchemaSource::InRange { has_changes },
            )?;
            // An empty starting table may acquire its initial partitioning before
            // the first change. All subsequent metadata must match the read layout.
            if !has_changes {
                if current.metadata().partition_columns() != snapshot.metadata().partition_columns()
                    && (version > start || has_active_files(&table).await?)
                {
                    return plan_err!(
                        "Change data feed cannot read incompatible partition schema at version {version}"
                    );
                }
                continue;
            }
            let cdc = actions
                .iter()
                .filter_map(|action| match action {
                    Action::Cdc(cdc) => Some(Add {
                        path: cdc.path.clone(),
                        partition_values: cdc.partition_values.clone(),
                        size: cdc.size,
                        ..Default::default()
                    }),
                    _ => None,
                })
                .collect::<Vec<_>>();
            if !cdc.is_empty() {
                changes.push(ChangeFiles {
                    snapshot: current.clone(),
                    files: cdc,
                    exclude: None,
                    change_type: None,
                    timestamp,
                });
                continue;
            }
            // SPDX-SnippetBegin
            // SPDX-License-Identifier: Apache-2.0
            // SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/259dcff22f8579e1b582bc667eb64954e7dc1e90/spark/src/main/scala/org/apache/spark/sql/delta/commands/cdc/CDCReaderBase.scala#L636-L672
            // Inferred deletes in a replacing commit read files written with the old
            // schema. The start snapshot already reflects the replacement. As in
            // Delta, unavailable older history alone does not invalidate the range.
            if version > 0
                && actions.iter().any(|a| matches!(a, Action::Metadata(_)))
                && actions
                    .iter()
                    .any(|a| matches!(a, Action::Remove(r) if r.data_change))
            {
                if version > start {
                    validate_cdf_schema(&previous, &snapshot, CdfSchemaSource::RemovedFiles)?;
                } else {
                    let mut config = current.load_config().clone();
                    config.require_files = false;
                    let mut prior = DeltaTable::new(log_store.clone(), config);
                    if prior.load_version(start - 1).await.is_ok() {
                        validate_cdf_schema(
                            prior.snapshot()?,
                            &snapshot,
                            CdfSchemaSource::RemovedFiles,
                        )?;
                    }
                }
            }
            // SPDX-SnippetEnd
            let mut adds = BTreeMap::new();
            let mut removes = Vec::new();
            for action in actions {
                match action {
                    Action::Add(add) if add.data_change => {
                        adds.insert(crate::spec::utils::path_comparison_key(&add.path), add);
                    }
                    Action::Remove(remove) if remove.data_change => {
                        removes.push(remove);
                    }
                    _ => {}
                }
            }
            let mut deleted = Vec::new();
            for remove in removes {
                let old = removed_file(&mut table, version, remove).await?;
                if let Some(new) = adds.remove(&crate::spec::utils::path_comparison_key(&old.path))
                {
                    // A DV replacement changes visibility within one physical file.
                    if old.deletion_vector != new.deletion_vector {
                        changes.push(ChangeFiles {
                            snapshot: current.clone(),
                            files: vec![old.clone()],
                            exclude: Some(new.clone()),
                            change_type: Some("delete"),
                            timestamp,
                        });
                        changes.push(ChangeFiles {
                            snapshot: current.clone(),
                            files: vec![new],
                            exclude: Some(old),
                            change_type: Some("insert"),
                            timestamp,
                        });
                    }
                } else {
                    deleted.push(old);
                }
            }
            for (files, change_type) in [
                (deleted, "delete"),
                (adds.into_values().collect(), "insert"),
            ] {
                if !files.is_empty() {
                    changes.push(ChangeFiles {
                        snapshot: current.clone(),
                        files,
                        exclude: None,
                        change_type: Some(change_type),
                        timestamp,
                    });
                }
            }
        }
        Ok(Self {
            schema: feed_schema(snapshot.schema()),
            snapshot,
            log_store,
            changes,
        })
    }

    async fn scan_files(
        &self,
        session: &dyn Session,
        change: &ChangeFiles,
        config: &DeltaScanConfig,
        files: &[Add],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = config.schema.as_ref().ok_or_else(|| {
            datafusion::common::DataFusionError::Internal("Missing change data read schema".into())
        })?;
        if config.row_index_column_name.is_some()
            || files.iter().any(|file| file.deletion_vector.is_some())
        {
            let output = df_logical_schema(
                &self.snapshot,
                &None,
                &config.row_index_column_name,
                &None,
                &None,
                Some(schema.clone()),
            )?;
            return Ok(Arc::new(DeltaScanByAddsExec::new(
                build_eager_adds_input(files, session.config().target_partitions())?,
                self.log_store.config().location.clone(),
                self.snapshot.metadata().id().to_string(),
                self.snapshot.version(),
                schema.clone(),
                output,
                config.clone(),
                None,
                None,
                None,
                self.snapshot.load_config().catalog_managed_commits.clone(),
            )));
        }
        // The CDC type is a reserved, unmapped Parquet column even on mapped tables.
        let fields = schema
            .fields()
            .iter()
            .map(|field| {
                if field.name() == CHANGE_TYPE_COLUMN {
                    Arc::new(field.as_ref().clone().with_metadata(HashMap::from([
                        (
                            "delta.columnMapping.physicalName".to_string(),
                            CHANGE_TYPE_COLUMN.to_string(),
                        ),
                        (
                            FIELD_ALIASES_METADATA_KEY.to_string(),
                            format!("[\"{CHANGE_TYPE_COLUMN}\"]"),
                        ),
                    ])))
                } else {
                    field.clone()
                }
            })
            .collect::<Vec<_>>();
        let read_schema = Arc::new(Schema::new(fields));
        let kernel = StructType::try_from(read_schema.as_ref())?;
        // CDC files include _change_type; historical files use the selected read schema,
        // which can include newly added columns that must be filled with nulls.
        let snapshot = DeltaSnapshot::from_metadata_only_parts(
            self.log_store.as_ref(),
            change.snapshot.load_config().clone(),
            change.snapshot.version(),
            change.snapshot.protocol().clone(),
            change.snapshot.metadata().clone().with_schema(&kernel)?,
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )?;
        let physical = get_physical_schema(&kernel, snapshot.effective_column_mapping_mode())?;
        let partition_columns = snapshot.physical_partition_columns();
        let file_schema = Arc::new(Schema::new(
            physical
                .fields()
                .iter()
                .filter(|field| {
                    !partition_columns
                        .iter()
                        .any(|column| column.physical_name == *field.name())
                })
                .cloned()
                .collect::<Vec<_>>(),
        ));
        let output = df_logical_schema(
            &snapshot,
            &None,
            &config.row_index_column_name,
            &None,
            &None,
            Some(schema.clone()),
        )?;
        let projection = file_scan_projection_for_schema(&snapshot, config, &file_schema, &output)?;
        let scan_config = DeltaScanConfig {
            schema: Some(read_schema),
            ..config.clone()
        };
        let scan = build_file_scan_config(
            &snapshot,
            &self.log_store,
            files,
            &scan_config,
            FileScanParams {
                projection: Some(&projection),
                limit: None,
                pushdown_filter: None,
                sort_order: None,
                table_stats_mode: TableStatsMode::Unknown,
            },
            session,
            file_schema,
        )
        .await?;
        align_delta_scan_output(DataSourceExec::from_data_source(scan), output)
    }

    pub(crate) async fn scan(
        &self,
        session: &dyn Session,
        projection: Option<&[usize]>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut plans = Vec::new();
        let mut row_index_column = "__sail_cdf_row_index".to_string();
        while self.schema.field_with_name(&row_index_column).is_ok() {
            row_index_column.push('_');
        }
        for change in &self.changes {
            let mut fields = self.snapshot.schema().fields().to_vec();
            if change.change_type.is_none() {
                fields.push(Arc::new(Field::new(
                    CHANGE_TYPE_COLUMN,
                    DataType::Utf8,
                    true,
                )));
            }
            let config = DeltaScanConfig {
                schema: Some(Arc::new(Schema::new(fields))),
                row_index_column_name: change.exclude.as_ref().map(|_| row_index_column.clone()),
                ..Default::default()
            };
            let mut plan = self
                .scan_files(session, change, &config, &change.files)
                .await?;
            if let Some(exclude) = &change.exclude {
                let other = self
                    .scan_files(session, change, &config, std::slice::from_ref(exclude))
                    .await?;
                let left_key = Arc::new(Column::new(
                    &row_index_column,
                    plan.schema().index_of(&row_index_column)?,
                ));
                let right_key = Arc::new(Column::new(
                    &row_index_column,
                    other.schema().index_of(&row_index_column)?,
                ));
                plan = Arc::new(HashJoinExec::try_new(
                    Arc::new(CoalescePartitionsExec::new(plan)),
                    Arc::new(CoalescePartitionsExec::new(other)),
                    vec![(left_key, right_key)],
                    None,
                    &JoinType::LeftAnti,
                    None,
                    PartitionMode::CollectLeft,
                    NullEquality::NullEqualsNothing,
                    false,
                )?);
            }
            let mut expressions = self
                .snapshot
                .schema()
                .fields()
                .iter()
                .map(|field| {
                    Ok((
                        Arc::new(Column::new(
                            field.name(),
                            plan.schema().index_of(field.name())?,
                        )) as Arc<dyn PhysicalExpr>,
                        field.name().clone(),
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            let change_type: Arc<dyn PhysicalExpr> = match change.change_type {
                Some(value) => Arc::new(Literal::new(ScalarValue::Utf8(Some(value.to_string())))),
                None => Arc::new(Column::new(
                    CHANGE_TYPE_COLUMN,
                    plan.schema().index_of(CHANGE_TYPE_COLUMN)?,
                )),
            };
            expressions.extend([
                (change_type, CHANGE_TYPE_COLUMN.to_string()),
                (
                    Arc::new(Literal::new(ScalarValue::Int64(Some(
                        change.snapshot.version(),
                    )))),
                    COMMIT_VERSION_COLUMN.to_string(),
                ),
                (
                    Arc::new(Literal::new(ScalarValue::TimestampMicrosecond(
                        Some(change.timestamp.checked_mul(1000).ok_or_else(|| {
                            datafusion::common::DataFusionError::Plan(
                                "Delta commit timestamp exceeds microsecond range".into(),
                            )
                        })?),
                        Some("UTC".into()),
                    ))),
                    COMMIT_TIMESTAMP_COLUMN.to_string(),
                ),
            ]);
            plans.push(
                Arc::new(ProjectionExec::try_new(expressions, plan)?) as Arc<dyn ExecutionPlan>
            );
        }
        let plan: Arc<dyn ExecutionPlan> = if plans.is_empty() {
            Arc::new(EmptyExec::new(self.schema.clone()))
        } else {
            UnionExec::try_new(plans)?
        };
        match projection {
            Some(indices) => Ok(Arc::new(ProjectionExec::try_new(
                indices
                    .iter()
                    .map(|&index| {
                        let name = self.schema.field(index).name();
                        (
                            Arc::new(Column::new(name, index)) as Arc<dyn PhysicalExpr>,
                            name.clone(),
                        )
                    })
                    .collect::<Vec<_>>(),
                plan,
            )?)),
            None => Ok(plan),
        }
    }
}

enum CdfSchemaSource {
    InRange { has_changes: bool },
    RemovedFiles,
}

fn validate_cdf_schema(
    historical: &DeltaSnapshot,
    read: &DeltaSnapshot,
    source: CdfSchemaSource,
) -> Result<()> {
    let has_rows = match source {
        CdfSchemaSource::InRange { has_changes } => has_changes,
        CdfSchemaSource::RemovedFiles => true,
    };
    let old_mode = historical.effective_column_mapping_mode();
    let read_mode = read.effective_column_mapping_mode();
    let version = historical.version();
    // Inferred deletes must use the old file layout too: partition values
    // recovered from the wrong set of partition keys can silently become NULL.
    // For removed files on mapped tables, RESTORE can undo a partition column
    // rename without changing physical partition keys (column IDs and types
    // are still validated below).
    let partition_columns_match = match source {
        CdfSchemaSource::RemovedFiles => {
            let old_keys = historical.physical_partition_columns();
            let read_keys = read.physical_partition_columns();
            old_keys.len() == read_keys.len()
                && old_keys
                    .iter()
                    .zip(read_keys.iter())
                    .all(|(old, new)| old.physical_name == new.physical_name)
        }
        CdfSchemaSource::InRange { .. } => {
            historical.metadata().partition_columns() == read.metadata().partition_columns()
        }
    };
    if has_rows && !partition_columns_match {
        return plan_err!(
            "Change data feed cannot read incompatible partition schema at version {version}"
        );
    }
    if old_mode != ColumnMappingMode::None && old_mode != read_mode {
        return plan_err!(
            "Change data feed cannot read incompatible schema at version {version}: column mapping changed"
        );
    }
    let compatibility = SchemaCompatibility {
        has_rows,
        mapping_upgrade: old_mode != read_mode,
        // A replacement may reassign IDs before the first rows are written.
        // Name-mapped reads always resolve by physical name, never by ID.
        check_ids: has_rows && read_mode == ColumnMappingMode::Id,
    };
    // The schema before the starting commit describes files, not an in-range
    // metadata transition. RESTORE can undo a rename while keeping the same
    // physical columns. Keep validating IDs in ID mode and types in both modes.
    if matches!(source, CdfSchemaSource::RemovedFiles) && old_mode != ColumnMappingMode::None {
        return compatibility.validate(
            &make_physical_arrow_schema(historical.schema(), old_mode),
            &make_physical_arrow_schema(read.schema(), read_mode),
            version,
        );
    }
    compatibility.validate(historical.schema(), read.schema(), version)
}

pub(crate) fn validate_read_schema(historical: &Schema, read: &Schema, version: i64) -> Result<()> {
    SchemaCompatibility {
        has_rows: true,
        mapping_upgrade: false,
        check_ids: true,
    }
    .validate(historical, read, version)
}

async fn has_active_files(table: &DeltaTable) -> Result<bool> {
    let snapshot = table.snapshot()?;
    let mut config = snapshot.load_config().clone();
    if config.require_files {
        return Ok(!snapshot.adds().is_empty());
    }
    config.require_files = true;
    let mut full = DeltaTable::new(table.log_store(), config);
    full.load_version(snapshot.version()).await?;
    Ok(!full.snapshot()?.adds().is_empty())
}

struct SchemaCompatibility {
    has_rows: bool,
    mapping_upgrade: bool,
    check_ids: bool,
}

impl SchemaCompatibility {
    fn validate(&self, historical: &Schema, read: &Schema, version: i64) -> Result<()> {
        if let Some(field) = self.incompatible_read_field(historical.fields(), read.fields()) {
            return plan_err!(
                "Change data feed cannot read incompatible schema at version {version}: column {}",
                field.name()
            );
        }
        Ok(())
    }

    fn incompatible_read_field<'a>(
        &self,
        historical: &'a Fields,
        read: &'a Fields,
    ) -> Option<&'a FieldRef> {
        // Older files can supply a null for a newly added field only if it is nullable.
        historical
            .iter()
            .find(|field| {
                read.find(field.name())
                    .is_none_or(|(_, target)| !self.read_compatible_field(field, target))
            })
            .or_else(|| {
                read.iter().find(|field| {
                    self.has_rows && !field.is_nullable() && historical.find(field.name()).is_none()
                })
            })
    }

    fn read_compatible_field(&self, historical: &Field, read: &Field) -> bool {
        if historical.is_nullable() && !read.is_nullable() {
            return false;
        }
        // Enabling column mapping preserves the old Parquet names. Historical
        // columns have no IDs yet, so only the physical path can identify them.
        if self.mapping_upgrade {
            if read
                .metadata()
                .get("delta.columnMapping.physicalName")
                .is_some_and(|name| name != historical.name())
            {
                return false;
            }
        } else if historical
            .metadata()
            .get("delta.columnMapping.physicalName")
            != read.metadata().get("delta.columnMapping.physicalName")
            || (self.check_ids
                && historical.metadata().get("delta.columnMapping.id")
                    != read.metadata().get("delta.columnMapping.id"))
        {
            return false;
        }
        match (historical.data_type(), read.data_type()) {
            (DataType::Struct(historical), DataType::Struct(read)) => {
                self.incompatible_read_field(historical, read).is_none()
            }
            (DataType::List(historical), DataType::List(read))
            | (DataType::LargeList(historical), DataType::LargeList(read)) => {
                self.read_compatible_field(historical, read)
            }
            (DataType::Map(historical, historical_sorted), DataType::Map(read, read_sorted)) => {
                historical_sorted == read_sorted && self.read_compatible_field(historical, read)
            }
            (DataType::Null, _) => true,
            (historical, read) => historical == read,
        }
    }
}

async fn removed_file(table: &mut DeltaTable, version: i64, remove: Remove) -> Result<Add> {
    if let (Some(size), Some(partition_values)) = (remove.size, remove.partition_values.clone()) {
        return Ok(Add {
            path: remove.path,
            size,
            partition_values,
            deletion_vector: remove.deletion_vector,
            ..Default::default()
        });
    }
    if version == 0 {
        return plan_err!("Invalid remove action in Delta version 0");
    }
    let mut config = table.snapshot()?.load_config().clone();
    config.require_files = true;
    let mut previous = DeltaTable::new(table.log_store(), config);
    previous.load_version(version - 1).await?;
    previous
        .snapshot()?
        .adds()
        .iter()
        .find(|add| {
            crate::spec::logical_file_key(&add.path, add.deletion_vector.as_ref())
                == crate::spec::logical_file_key(&remove.path, remove.deletion_vector.as_ref())
        })
        .cloned()
        .ok_or_else(|| {
            datafusion::common::DataFusionError::Execution(format!(
                "Cannot resolve removed file {} at version {version}",
                remove.path
            ))
        })
}

async fn cdf_version_timestamp(
    table: &DeltaTable,
    timestamps: &BTreeMap<i64, i64>,
    version: i64,
) -> Result<i64> {
    let snapshot = table.snapshot()?;
    if !version_uses_in_commit_timestamps(version, snapshot.protocol(), snapshot.metadata())
        && let Some(timestamp) = timestamps.get(&version)
    {
        return Ok(*timestamp);
    }
    Ok(table.get_version_timestamp(version).await?)
}

async fn timestamp_bound(
    table: &DeltaTable,
    latest: i64,
    timestamps: &BTreeMap<i64, i64>,
    timestamp: i64,
    starting: bool,
) -> Result<i64> {
    if timestamp > cdf_version_timestamp(table, timestamps, latest).await? {
        let boundary = if starting {
            "startingTimestamp"
        } else {
            "endingTimestamp"
        };
        return plan_err!("{boundary} is after the latest Delta commit");
    }
    let (mut low, mut high) = (0, latest);
    let mut result = if starting { latest + 1 } else { -1 };
    while low <= high {
        let middle = low + (high - low) / 2;
        let value = cdf_version_timestamp(table, timestamps, middle).await?;
        if (starting && value >= timestamp) || (!starting && value > timestamp) {
            if starting {
                result = middle;
            }
            high = middle - 1;
        } else {
            if !starting {
                result = middle;
            }
            low = middle + 1;
        }
    }
    Ok(result)
}
