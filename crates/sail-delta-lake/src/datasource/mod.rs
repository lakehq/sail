// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/3607c314cbdd2ad06c6ee0677b92a29f695c71f3/crates/core/src/delta_datafusion/mod.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::common::stats::{ColumnStatistics, Precision, Statistics};
use datafusion::datasource::object_store::ObjectStoreUrl;
pub use sail_common_datafusion::datasource::MERGE_FILE_COLUMN as PATH_COLUMN;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::datasource::file_metadata::FileMetadataField;
use crate::options::DeltaLogReplayStrategy;
use crate::snapshot::SnapshotPruningStats;
use crate::spec::{Add, DeltaError as DeltaTableError, DeltaResult, VersionChecksum};
use crate::table::DeltaSnapshot;
pub const COMMIT_VERSION_COLUMN: &str = "_commit_version";
pub const COMMIT_TIMESTAMP_COLUMN: &str = "_commit_timestamp";

pub mod actions;
pub(crate) mod deletion_vector;
pub mod expressions;
pub(crate) mod file_metadata;
pub mod pruning;
pub mod scan;
pub mod schema;

// Re-exports
pub use actions::{adds_to_remove_actions, partitioned_file_from_action};
pub use expressions::{
    PredicateProperties, collect_physical_columns, get_pushdown_filters,
    physical_predicate_uses_struct_value, predicate_uses_struct_value,
    rewrite_predicate_for_column_mapping, simplify_expr,
};
pub use scan::build_file_scan_config;
pub use schema::df_logical_schema;

pub(crate) fn create_object_store_url(location: &Url) -> DeltaResult<ObjectStoreUrl> {
    Ok(ObjectStoreUrl::parse(
        &location[..url::Position::BeforePath],
    )?)
}

impl DeltaSnapshot {
    pub(crate) fn datafusion_table_statistics(&self) -> Option<Statistics> {
        if self.load_config().require_files {
            self.datafusion_table_statistics_for_adds(self.adds())
        } else {
            self.validated_version_checksum()
                .and_then(|checksum| self.datafusion_table_statistics_from_checksum(checksum))
        }
    }

    /// A matching log header does not verify the active files. Even an empty checksum
    /// or one containing allFiles can only provide estimates until file replay.
    pub(crate) fn datafusion_table_statistics_from_checksum(
        &self,
        checksum: &VersionChecksum,
    ) -> Option<Statistics> {
        if !self.has_authoritative_header() {
            return None;
        }
        if let Some(all_files) = checksum.all_files.as_deref()
            && let Ok(files) = self.build_files_batch_from_adds(all_files)
            && let Ok(pruning_stats) = SnapshotPruningStats::try_new(&files, self)
            && let Some(statistics) = pruning_stats.statistics()
        {
            return Some(statistics.to_inexact());
        }

        let num_rows = estimate_rows_from_checksum(
            checksum,
            self.schema(),
            self.metadata().partition_columns(),
        );
        let total_byte_size = usize::try_from(checksum.table_size_bytes)
            .map(Precision::Inexact)
            .unwrap_or(Precision::Absent);
        let column_statistics = vec![ColumnStatistics::new_unknown(); self.schema().fields().len()];
        Some(Statistics {
            num_rows,
            total_byte_size,
            column_statistics,
        })
    }

    pub(crate) fn datafusion_table_statistics_from_checkpoint_summary(
        &self,
        session: &dyn datafusion::catalog::Session,
        summary: &crate::snapshot::cache::CheckpointPartitionSummary,
        partition_predicate: Option<&datafusion::logical_expr::Expr>,
    ) -> Option<Statistics> {
        use datafusion::arrow::array::{Array, BooleanArray, RecordBatch, new_empty_array};
        use datafusion::arrow::record_batch::RecordBatchOptions;
        use datafusion::common::ToDFSchema;
        use datafusion::common::scalar::ScalarValue;

        let schema = self.schema();
        let partition_cols = self.metadata().partition_columns();
        let num_parts = summary.partitions.len();
        if num_parts == 0 {
            return Some(Statistics {
                num_rows: Precision::Inexact(0),
                total_byte_size: Precision::Inexact(0),
                column_statistics: vec![ColumnStatistics::new_unknown(); schema.fields().len()],
            });
        }

        // Evaluate partition predicate against the compact 1-row-per-partition summary.
        let keep_mask: Vec<bool> = if let Some(predicate) = partition_predicate
            && !partition_cols.is_empty()
        {
            let referenced = predicate.column_refs();
            let mut fields = Vec::new();
            let mut columns = Vec::new();
            for (part_idx, name) in partition_cols.iter().enumerate() {
                if !referenced.iter().any(|c| c.name == *name) {
                    continue;
                }
                let field = schema.field_with_name(name).ok()?;
                let values: Vec<ScalarValue> = summary
                    .partitions
                    .iter()
                    .map(|p| p.partition_values[part_idx].clone())
                    .collect();
                let col = if values.is_empty() {
                    new_empty_array(field.data_type())
                } else {
                    pruning::canonicalize_float_nan_array(ScalarValue::iter_to_array(values).ok()?)
                };
                fields.push(field.clone().with_nullable(true));
                columns.push(col);
            }
            if fields.is_empty() {
                vec![true; num_parts]
            } else {
                let batch = RecordBatch::try_new_with_options(
                    Arc::new(Schema::new(fields)),
                    columns,
                    &RecordBatchOptions::new().with_row_count(Some(num_parts)),
                )
                .ok()?;
                let df_schema = batch.schema().to_dfschema().ok()?;
                let pred = crate::physical_plan::planner::metadata_predicate::canonicalize_float_comparisons(
                    predicate.clone(),
                    &df_schema,
                )
                .ok()?;
                let phys = session.create_physical_expr(pred, &df_schema).ok()?;
                let phys = pruning::canonicalize_physical_predicate_floats(phys).ok()?;
                let evaluated = phys.evaluate(&batch).ok()?.into_array(num_parts).ok()?;
                let mask = evaluated.as_any().downcast_ref::<BooleanArray>()?;
                (0..num_parts)
                    .map(|i| mask.is_valid(i) && mask.value(i))
                    .collect()
            }
        } else {
            vec![true; num_parts]
        };

        let mut total_rows = 0usize;
        let mut total_bytes = 0usize;
        for (idx, part) in summary.partitions.iter().enumerate() {
            if keep_mask[idx] {
                total_rows = total_rows.saturating_add(part.num_rows);
                total_bytes = total_bytes.saturating_add(part.total_bytes);
            }
        }

        let mut column_statistics = vec![ColumnStatistics::new_unknown(); schema.fields().len()];
        for (part_idx, name) in partition_cols.iter().enumerate() {
            let Ok(col_idx) = schema.index_of(name) else {
                continue;
            };
            let mut distinct: HashSet<ScalarValue> = HashSet::new();
            let mut null_rows = 0usize;
            let mut min_val: Option<ScalarValue> = None;
            let mut max_val: Option<ScalarValue> = None;
            for (row_idx, part) in summary.partitions.iter().enumerate() {
                if !keep_mask[row_idx] || part.num_rows == 0 {
                    continue;
                }
                let sv = &part.partition_values[part_idx];
                if sv.is_null() {
                    null_rows = null_rows.saturating_add(part.num_rows);
                } else {
                    distinct.insert(sv.clone());
                    min_val = match min_val {
                        None => Some(sv.clone()),
                        Some(cur) => {
                            if sv < &cur {
                                Some(sv.clone())
                            } else {
                                Some(cur)
                            }
                        }
                    };
                    max_val = match max_val {
                        None => Some(sv.clone()),
                        Some(cur) => {
                            if sv > &cur {
                                Some(sv.clone())
                            } else {
                                Some(cur)
                            }
                        }
                    };
                }
            }
            column_statistics[col_idx] = ColumnStatistics {
                null_count: Precision::Inexact(null_rows),
                min_value: min_val.map(Precision::Inexact).unwrap_or(Precision::Absent),
                max_value: max_val.map(Precision::Inexact).unwrap_or(Precision::Absent),
                sum_value: Precision::Absent,
                distinct_count: Precision::Inexact(distinct.len()),
                byte_size: Precision::Absent,
            };
        }

        Some(Statistics {
            num_rows: Precision::Inexact(total_rows),
            total_byte_size: Precision::Inexact(total_bytes),
            column_statistics,
        })
    }

    pub(crate) fn datafusion_table_statistics_for_adds(&self, adds: &[Add]) -> Option<Statistics> {
        if !self.load_config().require_files {
            return None;
        }
        let mut statistics = if let Some(indices) = self.add_indices_for_slice(adds) {
            self.statistics_for_indices(&indices)?
        } else {
            let files = self.build_files_batch_from_adds(adds).ok()?;
            SnapshotPruningStats::try_new(&files, self)
                .ok()?
                .statistics()?
        };
        // ProjectionExec propagates extrema and null counts through casts without proving that
        // the cast is total or order preserving. Delta's typed logical resolver consumes the exact
        // evidence; physical statistics remain estimates so the generic aggregate rule cannot
        // turn an unsafe projected cast into a literal.
        statistics.column_statistics = statistics
            .column_statistics
            .into_iter()
            .map(ColumnStatistics::to_inexact)
            .collect();
        Some(statistics)
    }

    pub(crate) fn datafusion_table_statistics_for_indices(
        &self,
        indices: &[usize],
    ) -> Option<Statistics> {
        if !self.load_config().require_files {
            return None;
        }
        let mut statistics = self.statistics_for_indices(indices)?;
        statistics.column_statistics = statistics
            .column_statistics
            .into_iter()
            .map(ColumnStatistics::to_inexact)
            .collect();
        Some(statistics)
    }

    fn statistics_for_indices(&self, indices: &[usize]) -> Option<Statistics> {
        if indices.len() == self.adds().len()
            && indices.iter().enumerate().all(|(pos, &idx)| pos == idx)
        {
            return self.pruning_stats().ok()?.statistics();
        }
        let files = self.files_batch_for_indices(indices).ok()?;
        SnapshotPruningStats::try_new(&files, self)
            .ok()?
            .statistics()
    }
}

pub(crate) fn estimate_datatype_row_bytes(data_type: &DataType) -> usize {
    match data_type {
        DataType::Null => 0,
        DataType::Boolean | DataType::Int8 | DataType::UInt8 => 1,
        DataType::Int16 | DataType::UInt16 | DataType::Float16 => 2,
        DataType::Int32
        | DataType::UInt32
        | DataType::Float32
        | DataType::Date32
        | DataType::Time32(_)
        | DataType::Decimal32(_, _) => 4,
        DataType::Int64
        | DataType::UInt64
        | DataType::Float64
        | DataType::Date64
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
        | DataType::Duration(_)
        | DataType::Interval(_)
        | DataType::Decimal64(_, _) => 8,
        DataType::Decimal128(_, _) => 16,
        DataType::Decimal256(_, _) => 32,
        DataType::FixedSizeBinary(width) => usize::try_from(*width).unwrap_or(8).max(1),
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView => 20,
        DataType::Dictionary(_, value_type) => estimate_datatype_row_bytes(value_type),
        DataType::RunEndEncoded(_, values) => estimate_datatype_row_bytes(values.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .map(|f| estimate_datatype_row_bytes(f.data_type()))
            .fold(0usize, usize::saturating_add)
            .max(8),
        DataType::List(elem)
        | DataType::LargeList(elem)
        | DataType::ListView(elem)
        | DataType::LargeListView(elem) => estimate_datatype_row_bytes(elem.data_type())
            .saturating_mul(2)
            .max(16),
        DataType::FixedSizeList(elem, len) => {
            let count = usize::try_from(*len).unwrap_or(1).max(1);
            estimate_datatype_row_bytes(elem.data_type())
                .saturating_mul(count)
                .max(8)
        }
        DataType::Map(entries, _) => estimate_datatype_row_bytes(entries.data_type())
            .saturating_mul(2)
            .max(16),
        DataType::Union(_, _) => 16,
    }
}

pub(crate) fn estimate_schema_row_bytes(schema: &Schema, partition_columns: &[String]) -> usize {
    let mut non_partition_width = 0usize;
    let mut non_partition_count = 0usize;
    let mut total_width = 0usize;
    for field in schema.fields() {
        let w = estimate_datatype_row_bytes(field.data_type());
        total_width = total_width.saturating_add(w);
        if !partition_columns.iter().any(|p| p == field.name()) {
            non_partition_width = non_partition_width.saturating_add(w);
            non_partition_count += 1;
        }
    }
    let width = if non_partition_count > 0 {
        non_partition_width
    } else {
        total_width
    };
    width.max(1)
}

pub(crate) fn estimate_rows_from_checksum(
    checksum: &VersionChecksum,
    schema: &Schema,
    partition_columns: &[String],
) -> Precision<usize> {
    if checksum.num_files == 0 || checksum.table_size_bytes == 0 {
        return Precision::Inexact(0);
    }
    let Ok(bytes) = usize::try_from(checksum.table_size_bytes) else {
        return Precision::Absent;
    };
    let row_bytes = estimate_schema_row_bytes(schema, partition_columns);
    let estimated_physical = bytes.div_ceil(row_bytes).max(1);
    let estimated_live = match checksum
        .num_deleted_records_opt
        .and_then(|d| usize::try_from(d).ok())
    {
        Some(deleted) if deleted > 0 => estimated_physical.saturating_sub(deleted).max(1),
        _ => estimated_physical,
    };
    Precision::Inexact(estimated_live)
}

#[derive(Debug, Clone)]
/// Used to specify if additional metadata columns are exposed to the user
pub struct DeltaScanConfigBuilder {
    /// Include the source path for each record. The name of this column is determined by `file_column_name`
    include_file_column: bool,
    /// Column name that contains the source path.
    ///
    /// If include_file_column is true and the name is None then it will be auto-generated
    /// Otherwise the user provided name will be used
    file_column_name: Option<String>,
    /// Whether to wrap partition values in a dictionary encoding to potentially save space
    wrap_partition_values: bool,
    /// Whether to push down filter in end result or just prune the files
    enable_parquet_pushdown: bool,
    /// Schema to scan table with
    schema: Option<SchemaRef>,
    /// Include commit version/timestamp virtual columns.
    include_commit_metadata: bool,
    /// Column name that contains the commit version.
    commit_version_column_name: Option<String>,
    /// Column name that contains the commit timestamp.
    commit_timestamp_column_name: Option<String>,
    /// Strategy for log replay planning.
    delta_log_replay_strategy: DeltaLogReplayStrategy,
}

impl Default for DeltaScanConfigBuilder {
    fn default() -> Self {
        DeltaScanConfigBuilder {
            include_file_column: false,
            file_column_name: None,
            wrap_partition_values: true,
            enable_parquet_pushdown: true,
            schema: None,
            include_commit_metadata: false,
            commit_version_column_name: None,
            commit_timestamp_column_name: None,
            delta_log_replay_strategy: DeltaLogReplayStrategy::Auto,
        }
    }
}

impl DeltaScanConfigBuilder {
    /// Construct a new instance of `DeltaScanConfigBuilder`
    pub fn new() -> Self {
        Self::default()
    }

    /// Indicate that a column containing a records file path is included.
    /// Column name is generated and can be determined once this Config is built
    pub fn with_file_column(mut self, include: bool) -> Self {
        self.include_file_column = include;
        self.file_column_name = None;
        self
    }

    /// Use the provided [SchemaRef] for the [DeltaScan]
    pub fn with_schema(mut self, schema: SchemaRef) -> Self {
        self.schema = Some(schema);
        self
    }

    /// Indicate that commit metadata virtual columns are included.
    pub fn with_commit_metadata_columns(mut self, include: bool) -> Self {
        self.include_commit_metadata = include;
        self
    }

    /// Configure replay strategy for log replay planning.
    pub fn with_delta_log_replay_strategy(mut self, strategy: DeltaLogReplayStrategy) -> Self {
        self.delta_log_replay_strategy = strategy;
        self
    }

    /// Build a DeltaScanConfig and ensure no column name conflicts occur during downstream processing
    pub fn build(&self, snapshot: &DeltaSnapshot) -> DeltaResult<DeltaScanConfig> {
        let file_column_name = if self.include_file_column {
            let input_schema = snapshot.input_schema()?;
            let mut column_names: HashSet<&String> = HashSet::new();
            for field in input_schema.fields.iter() {
                column_names.insert(field.name());
            }

            match &self.file_column_name {
                Some(name) => {
                    if column_names.contains(name) {
                        return Err(DeltaTableError::generic(format!(
                            "Unable to add file path column since column with name {name} exits"
                        )));
                    }

                    Some(name.to_owned())
                }
                None => {
                    let prefix = PATH_COLUMN;
                    let mut idx = 0;
                    let mut name = prefix.to_owned();

                    while column_names.contains(&name) {
                        idx += 1;
                        name = format!("{prefix}_{idx}");
                    }

                    Some(name)
                }
            }
        } else {
            None
        };

        let (commit_version_column_name, commit_timestamp_column_name) =
            if self.include_commit_metadata {
                let input_schema = snapshot.input_schema()?;
                let mut column_names: HashSet<String> = input_schema
                    .fields
                    .iter()
                    .map(|f| f.name().clone())
                    .collect();
                if let Some(file_column_name) = &file_column_name {
                    column_names.insert(file_column_name.clone());
                }

                let mut unique_name = |base: &str| -> String {
                    if !column_names.contains(base) {
                        column_names.insert(base.to_string());
                        return base.to_string();
                    }
                    let mut idx = 0;
                    loop {
                        idx += 1;
                        let candidate = format!("{base}_{idx}");
                        if !column_names.contains(&candidate) {
                            column_names.insert(candidate.clone());
                            return candidate;
                        }
                    }
                };

                (
                    Some(
                        self.commit_version_column_name
                            .clone()
                            .unwrap_or_else(|| unique_name(COMMIT_VERSION_COLUMN)),
                    ),
                    Some(
                        self.commit_timestamp_column_name
                            .clone()
                            .unwrap_or_else(|| unique_name(COMMIT_TIMESTAMP_COLUMN)),
                    ),
                )
            } else {
                (None, None)
            };

        Ok(DeltaScanConfig {
            file_column_name,
            file_metadata: vec![],
            row_index_column_name: None,
            hash_partition_files: false,
            wrap_partition_values: self.wrap_partition_values,
            enable_parquet_pushdown: self.enable_parquet_pushdown,
            schema: self.schema.clone(),
            commit_version_column_name,
            commit_timestamp_column_name,
            delta_log_replay_strategy: self.delta_log_replay_strategy,
            metadata_aggregate: None,
            row_tracking_columns: None,
        })
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
/// Include additional metadata columns during a [`DeltaScan`]
pub struct DeltaScanConfig {
    /// Selected children of Spark's hidden file metadata struct.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) file_metadata: Vec<FileMetadataField>,
    /// Include the source path for each record
    pub file_column_name: Option<String>,
    /// Include the file-local row index for each record.
    pub row_index_column_name: Option<String>,
    /// Require file metadata to be hash partitioned by its decoded path before scanning.
    pub hash_partition_files: bool,
    /// Wrap partition values in a dictionary encoding
    pub wrap_partition_values: bool,
    /// Allow pushdown of the scan filter
    pub enable_parquet_pushdown: bool,
    /// Schema to read as
    pub schema: Option<SchemaRef>,
    /// Commit version virtual column name.
    pub commit_version_column_name: Option<String>,
    /// Commit timestamp virtual column name.
    pub commit_timestamp_column_name: Option<String>,
    /// Strategy for log replay planning.
    #[serde(default)]
    pub delta_log_replay_strategy: DeltaLogReplayStrategy,
    /// Emit file-level group values and row-count weights for metadata aggregation.
    pub metadata_aggregate: Option<DeltaMetadataAggregateConfig>,
    /// Materialize stable row tracking columns during scan.
    #[serde(default)]
    pub(crate) row_tracking_columns: Option<RowTrackingScanColumns>,
}

impl DeltaScanConfig {
    /// Rewrites carry the effective tracking values alongside the data columns.
    pub(crate) fn enable_row_tracking(
        &mut self,
        snapshot: &DeltaSnapshot,
        schema: &SchemaRef,
        columns: &Option<(String, String)>,
    ) -> SchemaRef {
        if let Some(names) = columns {
            let mut tracking = RowTrackingScanColumns::new(snapshot, names.clone());
            // The DV writer and the default row ID calculation share one physical index.
            if let Some(index) = &self.row_index_column_name {
                tracking.row_index.clone_from(index);
            }
            self.row_tracking_columns = Some(tracking);
        }
        with_row_tracking_fields(schema, columns)
    }

    pub(crate) fn file_constants_name(&self) -> &str {
        self.row_tracking_columns
            .as_ref()
            .map_or(file_metadata::METADATA, |tracking| &tracking.file_constants)
    }

    /// The scan preserves FileMetadataField::ALL order. Row-dependent fields
    /// follow the file constants and are assembled after reading Parquet.
    pub(crate) fn file_constants(&self) -> &[FileMetadataField] {
        let end = self
            .file_metadata
            .partition_point(|field| !field.is_row_tracking());
        &self.file_metadata[..end]
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RowTrackingScanColumns {
    pub row_id: String,
    pub commit_version: String,
    pub base_row_id: String,
    pub default_commit_version: String,
    pub row_index: String,
    pub file_constants: String,
}

pub(crate) fn with_row_tracking_fields(
    schema: &SchemaRef,
    columns: &Option<(String, String)>,
) -> SchemaRef {
    let Some((id, version)) = columns else {
        return Arc::clone(schema);
    };
    let mut fields = schema.fields().to_vec();
    fields.extend([id, version].map(|name| Arc::new(Field::new(name, DataType::Int64, true))));
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

impl RowTrackingScanColumns {
    pub(crate) fn rewrite_columns(
        snapshot: &DeltaSnapshot,
    ) -> datafusion::common::Result<Option<(String, String)>> {
        Self::rewrite_columns_for_write(snapshot, &[])
    }

    /// Schema evolution can add a user column with the same name as an
    /// internal alias. Reserve incoming names as well as the stored schema.
    pub(crate) fn rewrite_columns_for_write(
        snapshot: &DeltaSnapshot,
        write_fields: &[FieldRef],
    ) -> datafusion::common::Result<Option<(String, String)>> {
        if !Self::enabled(snapshot) {
            return Ok(None);
        }
        // Physical names can coincide with operation tags and other internal
        // fields, or contain dots. Keep them out of expression resolution.
        Self::names(snapshot)?;
        let unique = |base| Self::unique_column(snapshot, base, write_fields);
        Ok(Some((
            unique("__sail_delta_row_id"),
            unique("__sail_delta_row_commit_version"),
        )))
    }

    pub(crate) fn enabled(snapshot: &DeltaSnapshot) -> bool {
        snapshot
            .protocol()
            .supports_writer_feature(&crate::spec::TableFeature::RowTracking)
            && snapshot.table_properties().enable_row_tracking()
            && !snapshot.table_properties().row_tracking_suspended()
    }

    pub(crate) fn names(snapshot: &DeltaSnapshot) -> datafusion::common::Result<(String, String)> {
        Self::physical_names(snapshot.table_properties())
    }

    pub(crate) fn physical_names(
        props: &crate::spec::TableProperties,
    ) -> datafusion::common::Result<(String, String)> {
        let (Some(row_id), Some(commit_version)) = (
            props.materialized_row_id_column_name(),
            props.materialized_row_commit_version_column_name(),
        ) else {
            return datafusion::common::plan_err!(
                "Row tracking is enabled but materialized row tracking column names are missing from table properties"
            );
        };
        Ok((row_id.to_string(), commit_version.to_string()))
    }

    /// Rewrites read both columns directly. A metadata projection can request either one.
    pub(crate) fn projected<'a>(
        &'a self,
        metadata: &'a [FileMetadataField],
    ) -> impl Iterator<Item = (FileMetadataField, &'a str)> {
        [
            (FileMetadataField::RowId, self.row_id.as_str()),
            (
                FileMetadataField::RowCommitVersion,
                self.commit_version.as_str(),
            ),
        ]
        .into_iter()
        .filter(move |(field, _)| metadata.is_empty() || metadata.contains(field))
    }

    // Scan projection matches physical and logical names. Keep temporary
    // columns distinct from both user data and the materialized columns.
    fn unique_column(snapshot: &DeltaSnapshot, base: &str, write_fields: &[FieldRef]) -> String {
        let mode = snapshot.effective_column_mapping_mode();
        let props = snapshot.table_properties();
        let mut name = base.to_string();
        while props.materialized_row_id_column_name() == Some(name.as_str())
            || props.materialized_row_commit_version_column_name() == Some(name.as_str())
            || snapshot
                .schema()
                .fields()
                .iter()
                .chain(write_fields)
                .any(|field| {
                    field.name().eq_ignore_ascii_case(&name)
                        || crate::schema::arrow_field_physical_name(field, mode) == name
                })
        {
            name.push('_');
        }
        name
    }

    pub fn new(snapshot: &DeltaSnapshot, (row_id, commit_version): (String, String)) -> Self {
        let unique = |base| Self::unique_column(snapshot, base, &[]);
        Self {
            base_row_id: unique("__sail_delta_rt_base_row_id"),
            default_commit_version: unique("__sail_delta_rt_default_commit_version"),
            row_index: unique("__sail_delta_rt_row_index"),
            file_constants: unique(file_metadata::METADATA),
            row_id,
            commit_version,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeltaMetadataAggregateConfig {
    pub group_columns: Vec<String>,
}
