// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, Int32Array, Int64Array, LargeStringArray, RecordBatch, StringArray, StringViewArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::{DFSchema, DataFusionError, Result, exec_err, not_impl_err, plan_err};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::simplify::SimplifyContextBuilder;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use futures::{StreamExt, TryStreamExt};
use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use parquet::arrow::{PARQUET_FIELD_ID_META_KEY, ProjectionMask};
use parquet::file::properties::WriterProperties;
use roaring::RoaringTreemap;
use sail_common::utils::parquet::SAIL_PARQUET_CREATED_BY;
use sail_common_datafusion::datasource::SourceInfo;
use sail_common_datafusion::lakeprocedure::{LakeProcedureInvocation, LakeProcedurePredicate};
use sail_common_datafusion::scan::ObjectStoreParquetReader;
use url::Url;

use super::arguments::optional_string_map;
use super::manifest::{
    MAX_ENTRIES, MAX_INPUT_BYTES, MAX_OUTPUT_BYTES, missing_counts, populate_counts, read_entries,
};
use super::snapshot::operation::PreparedSnapshotOperation;
use crate::IcebergWriterExecOptions;
use crate::datasource::predicate::Predicate;
use crate::io::deletion_vector::{DeletionVector, encode_deletion_vectors, read_deletion_vector};
use crate::io::{ManifestReadBudget, StoreContext};
use crate::lake_source::{IcebergReadPurpose, load_iceberg_read_table};
use crate::operations::snapshot::assign_parent_row_ids;
use crate::operations::write::arrow_parquet::ArrowParquetWriter;
use crate::operations::write::base_writer::DataFileWriter;
use crate::options::session_snapshot_properties;
use crate::physical_plan::write_location;
use crate::spec::delete_index::{PartitionKey, PositionDeleteFile};
use crate::spec::manifest::DELETE_FILE_PATH_ID;
use crate::spec::manifest_list::{ManifestListWriteContext, ManifestListWriter};
use crate::spec::snapshots::{SnapshotRetention, Summary, summary as summary_keys};
use crate::spec::types::PrimitiveType;
use crate::spec::types::values::{Literal, PrimitiveLiteral};
use crate::spec::{
    DataContentType, DataFile, DataFileFormat, Datum, FormatVersion, MAIN_BRANCH,
    ManifestContentType, ManifestEntry, ManifestFile, ManifestMetadata, ManifestStatus,
    ManifestWriter, Operation, SnapshotBuilder, SnapshotReference, TableMetadata, TableRequirement,
    TableUpdate,
};
use crate::table::files::{
    EntrySelection, ManifestScope, SnapshotScope, manifest_entries, scan_manifests_with_budget,
};
use crate::table::metadata_loader::table_metadata_location;

const TARGET_FILE_SIZE_PROPERTY: &str = "write.delete.target-file-size-bytes";
const DELETE_FORMAT_PROPERTY: &str = "write.delete.format.default";
const TABLE_FORMAT_PROPERTY: &str = "write.format.default";
const DELETE_GRANULARITY_PROPERTY: &str = "write.delete.granularity";
const DELETE_PARQUET_COMPRESSION_CODEC_PROPERTY: &str = "write.delete.parquet.compression-codec";
const DELETE_PARQUET_COMPRESSION_LEVEL_PROPERTY: &str = "write.delete.parquet.compression-level";
const PARQUET_COMPRESSION_CODEC_PROPERTY: &str = "write.parquet.compression-codec";
const PARQUET_COMPRESSION_LEVEL_PROPERTY: &str = "write.parquet.compression-level";

const DEFAULT_TARGET_FILE_SIZE: u64 = 64 * 1024 * 1024;
const DEFAULT_MIN_INPUT_FILES: usize = 5;
const DEFAULT_MAX_FILE_GROUP_SIZE: u64 = 100 * 1024 * 1024 * 1024;
const DEFAULT_MAX_FILE_GROUP_INPUT_FILES: usize = usize::MAX;
const DEFAULT_MAX_CONCURRENT_FILE_GROUPS: usize = 5;
const DEFAULT_PARTIAL_PROGRESS_MAX_COMMITS: usize = 10;

const POS_DELETE_FILE_PATH_COL: &str = "file_path";
const POS_DELETE_POS_COL: &str = "pos";
const POS_DELETE_ROW_COL: &str = "row";
const POS_DELETE_FILE_PATH_FIELD_ID_STR: &str = "2147483546";
const POS_DELETE_POS_FIELD_ID_STR: &str = "2147483545";
const POS_DELETE_ROW_FIELD_ID_STR: &str = "2147483544";
const DELETE_FILE_POS_ID: i32 = 2147483545;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RewriteJobOrder {
    None,
    BytesAsc,
    BytesDesc,
    FilesAsc,
    FilesDesc,
}

impl RewriteJobOrder {
    fn parse(raw: &str) -> Result<Self> {
        let normalized = raw.replacen('-', "_", 1).to_ascii_uppercase();
        match normalized.as_str() {
            "NONE" => Ok(Self::None),
            "BYTES_ASC" => Ok(Self::BytesAsc),
            "BYTES_DESC" => Ok(Self::BytesDesc),
            "FILES_ASC" => Ok(Self::FilesAsc),
            "FILES_DESC" => Ok(Self::FilesDesc),
            _ => plan_err!("Invalid rewrite job order name: {raw}"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PositionDeleteGranularity {
    File,
    Partition,
}

impl PositionDeleteGranularity {
    fn from_properties(properties: &HashMap<String, String>) -> Result<Self> {
        match properties
            .get(DELETE_GRANULARITY_PROPERTY)
            .map(String::as_str)
        {
            None => Ok(Self::Partition),
            Some(value) if value.eq_ignore_ascii_case("file") => Ok(Self::File),
            Some(value) if value.eq_ignore_ascii_case("partition") => Ok(Self::Partition),
            Some(value) => plan_err!("Unknown delete granularity: {value}"),
        }
    }
}

#[derive(Clone, Debug)]
struct RawRewriteOptions {
    rewrite_all: bool,
    target_file_size: Option<u64>,
    min_file_size: Option<u64>,
    max_file_size: Option<u64>,
    min_input_files: usize,
    max_file_group_size: u64,
    max_file_group_input_files: usize,
    max_concurrent_file_groups: usize,
    job_order: RewriteJobOrder,
    partial_progress_enabled: bool,
}

#[derive(Clone, Debug)]
struct ResolvedRewriteOptions {
    rewrite_all: bool,
    target_file_size: u64,
    min_file_size: u64,
    max_file_size: u64,
    write_max_file_size: u64,
    min_input_files: usize,
    max_file_group_size: u64,
    max_file_group_input_files: usize,
    max_concurrent_file_groups: usize,
    job_order: RewriteJobOrder,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct DeleteEntryKey {
    manifest_path: String,
    manifest_ordinal: usize,
}

#[derive(Clone, Debug)]
struct CandidateDeleteEntry {
    key: DeleteEntryKey,
    data_file: DataFile,
    size_bytes: u64,
    data_sequence_number: i64,
}

#[derive(Clone, Debug)]
struct PlannedDeleteGroup {
    partition_key: PartitionKey,
    spec_id: i32,
    partition: Vec<Option<Literal>>,
    entries: Vec<CandidateDeleteEntry>,
    input_bytes: u64,
    max_data_sequence_number: i64,
}

#[derive(Clone, Copy, Debug)]
struct LiveDataFile {
    sequence_number: i64,
    record_count: u64,
}

struct GroupCollectedDeletes {
    group: PlannedDeleteGroup,
    positions_by_file: BTreeMap<String, RoaringTreemap>,
}

struct AddedDeleteEntry {
    data_file: DataFile,
    data_sequence_number: i64,
}

pub(crate) struct RewritePositionDeleteFiles {
    raw_options: RawRewriteOptions,
    predicate: Option<Predicate>,
}

pub(super) async fn plan_predicate(
    session: &dyn Session,
    info: SourceInfo,
    mut predicates: Vec<LakeProcedurePredicate>,
    invocation: &LakeProcedureInvocation,
) -> Result<Option<Predicate>> {
    let _ = parse_raw_options(invocation)?;
    if predicates.len() > 1 {
        return plan_err!("rewrite_position_delete_files accepts at most one where predicate");
    }
    let Some(predicate) = predicates.pop() else {
        return Ok(None);
    };
    let (table, _) = load_iceberg_read_table(session, info, IcebergReadPurpose::DataScan).await?;
    let current_schema = table.metadata().current_schema().ok_or_else(|| {
        DataFusionError::Plan("Iceberg table metadata is missing the current schema".to_string())
    })?;
    let df_schema = Arc::new(DFSchema::try_from(predicate.schema)?);
    let context = SimplifyContextBuilder::default()
        .with_schema(Arc::clone(&df_schema))
        .with_config_options(Arc::new(session.config_options().clone()))
        .with_query_execution_start_time(session.execution_props().query_execution_start_time)
        .build();
    let simplifier = ExprSimplifier::new(context).with_max_cycles(10);
    let simplified = simplifier.simplify(simplifier.coerce(predicate.expr, &df_schema)?)?;
    let converted = Predicate::new(current_schema, &simplified);
    if !converted.supported() {
        return plan_err!(
            "Cannot convert Spark filter to Iceberg predicate: {}",
            simplified
        );
    }
    Ok(Some(converted))
}

impl RewritePositionDeleteFiles {
    pub(super) fn from_invocation(
        invocation: &LakeProcedureInvocation,
        predicate: Option<Predicate>,
    ) -> Result<Self> {
        let raw_options = parse_raw_options(invocation)?;
        Ok(Self {
            raw_options,
            predicate,
        })
    }

    pub(crate) async fn prepare(
        &self,
        ctx: &TaskContext,
        store: &StoreContext,
        table_url: &Url,
        metadata: &TableMetadata,
        output_schema: SchemaRef,
    ) -> Result<PreparedSnapshotOperation> {
        let custom_snapshot_properties = session_snapshot_properties(ctx.session_config())
            .map_err(|error| DataFusionError::Plan(error.to_string()))?;
        let empty = || -> Result<PreparedSnapshotOperation> {
            Ok(PreparedSnapshotOperation {
                changed: false,
                requirements: vec![],
                updates: vec![],
                staged_files: vec![],
                output: build_output(output_schema.clone(), 0, 0, 0, 0)?,
            })
        };

        let Some(parent) = metadata.current_snapshot() else {
            return empty();
        };
        if parent.key_id.is_some() || !metadata.encryption_keys.is_empty() {
            return not_impl_err!(
                "rewrite_position_delete_files does not support encrypted table metadata"
            );
        }

        let options = resolve_options(&self.raw_options, &metadata.properties)?;
        if metadata.format_version == FormatVersion::V1 {
            return empty();
        }
        let granularity = if metadata.format_version == FormatVersion::V3 {
            PositionDeleteGranularity::File
        } else {
            validate_v2_delete_format(&metadata.properties)?;
            PositionDeleteGranularity::from_properties(&metadata.properties)?
        };
        let parquet_properties = delete_parquet_properties(&metadata.properties)?;
        let data_url =
            write_location::resolve_data_location_from_properties(&metadata.properties, table_url)?;

        let current_schema = metadata.current_schema().ok_or_else(|| {
            DataFusionError::Execution("Iceberg table metadata is missing current schema".into())
        })?;
        let specs_by_id: HashMap<i32, _> = metadata
            .partition_specs
            .iter()
            .map(|spec| (spec.spec_id(), spec))
            .collect();

        let mut read_budget = ManifestReadBudget::new(MAX_INPUT_BYTES, MAX_ENTRIES);
        let manifests = scan_manifests_with_budget(
            store,
            metadata,
            &ManifestScope {
                snapshots: SnapshotScope::Current,
                content: None,
            },
            &mut read_budget,
        )
        .await?;

        let mut data_manifests = Vec::new();
        let mut delete_manifests = Vec::new();
        for manifest in manifests {
            match manifest.content {
                ManifestContentType::Data => data_manifests.push(manifest),
                ManifestContentType::Deletes => delete_manifests.push(manifest),
            }
        }
        if delete_manifests.is_empty() {
            return empty();
        }

        let mut loaded_delete_manifests = Vec::with_capacity(delete_manifests.len());
        let mut matching_candidates = Vec::new();
        let mut all_live_puffin_by_partition: HashMap<PartitionKey, Vec<CandidateDeleteEntry>> =
            HashMap::new();

        for mut descriptor in delete_manifests {
            let spec = specs_by_id
                .get(&descriptor.partition_spec_id)
                .copied()
                .ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "Delete manifest {} references unknown partition spec {}",
                        descriptor.manifest_path, descriptor.partition_spec_id
                    ))
                })?;
            let manifest_may_match = match (&self.predicate, descriptor.partitions.as_deref()) {
                (Some(predicate), Some(summaries)) => {
                    predicate.manifest(spec, summaries).may_match()
                }
                _ => true,
            };
            let (mut manifest_metadata, entries, _) =
                read_entries(store, &descriptor, &mut read_budget).await?;
            if missing_counts(&descriptor) {
                populate_counts(&mut descriptor, &entries)?;
            }
            manifest_metadata.format_version = metadata.format_version;

            for (ordinal, entry) in entries.iter().enumerate() {
                if !EntrySelection::live().matches(entry) {
                    continue;
                }
                if entry.data_file.content != DataContentType::PositionDeletes {
                    continue;
                }
                let seq = entry.sequence_number.ok_or_else(|| {
                    DataFusionError::Execution(
                        "Live position delete manifest entry is missing data sequence number"
                            .into(),
                    )
                })?;
                let size_bytes = delete_entry_size(&entry.data_file)?;
                let candidate = CandidateDeleteEntry {
                    key: DeleteEntryKey {
                        manifest_path: descriptor.manifest_path.clone(),
                        manifest_ordinal: ordinal,
                    },
                    data_file: entry.data_file.clone(),
                    size_bytes,
                    data_sequence_number: seq,
                };
                if candidate.data_file.is_deletion_vector() {
                    let pkey = PartitionKey::new(
                        candidate.data_file.partition_spec_id,
                        &candidate.data_file.partition,
                    );
                    all_live_puffin_by_partition
                        .entry(pkey)
                        .or_default()
                        .push(candidate.clone());
                }
                if manifest_may_match
                    && self.predicate.as_ref().is_none_or(|pred| {
                        pred.partition(spec, &entry.data_file.partition).may_match()
                    })
                {
                    matching_candidates.push(candidate);
                }
            }
            loaded_delete_manifests.push((descriptor, manifest_metadata, entries));
        }

        if matching_candidates.is_empty() {
            return empty();
        }
        // In format-version 3, position deletes are already stored as per-file deletion vectors.
        // Rewriting is only performed when legacy v2 position-delete files remain to be upgraded.
        if metadata.format_version == FormatVersion::V3
            && !matching_candidates
                .iter()
                .any(|entry| entry.data_file.file_format != DataFileFormat::Puffin)
        {
            return empty();
        }

        let planned_groups = select_delete_groups(matching_candidates, &options)?;
        if planned_groups.is_empty() {
            return empty();
        }

        let affected_partitions: HashSet<PartitionKey> = planned_groups
            .iter()
            .map(|group| group.partition_key.clone())
            .collect();

        // Index live data files only for partitions participating in a rewrite group.
        let mut live_data_files: HashMap<PartitionKey, HashMap<String, LiveDataFile>> =
            HashMap::new();
        for descriptor in &mut data_manifests {
            if missing_counts(descriptor) {
                let (_, entries, _) = read_entries(store, descriptor, &mut read_budget).await?;
                populate_counts(descriptor, &entries)?;
            }
            let entries = manifest_entries(store, descriptor).await?;
            for entry in entries {
                if !EntrySelection::live().matches(&entry)
                    || entry.data_file.content != DataContentType::Data
                {
                    continue;
                }
                let pkey = PartitionKey::new(
                    entry.data_file.partition_spec_id,
                    &entry.data_file.partition,
                );
                if !affected_partitions.contains(&pkey) {
                    continue;
                }
                let seq = entry.sequence_number.unwrap_or(0);
                live_data_files.entry(pkey).or_default().insert(
                    entry.data_file.file_path,
                    LiveDataFile {
                        sequence_number: seq,
                        record_count: entry.data_file.record_count,
                    },
                );
            }
        }
        // Ensure remaining untouched data manifests also have populated counts for v2/v3 manifest lists.
        for descriptor in &mut data_manifests {
            if missing_counts(descriptor) {
                let (_, entries, _) = read_entries(store, descriptor, &mut read_budget).await?;
                populate_counts(descriptor, &entries)?;
            }
        }

        let format_version = metadata.format_version;
        let live_data_files = Arc::new(live_data_files);
        let group_futures: Vec<_> = planned_groups
            .into_iter()
            .map(|group| {
                let store = store.clone();
                let live_data_files = Arc::clone(&live_data_files);
                async move {
                    let live_in_partition = live_data_files.get(&group.partition_key);
                    let positions_by_file =
                        collect_group_positions(&store, &group, live_in_partition, format_version)
                            .await?;
                    Ok::<_, DataFusionError>(GroupCollectedDeletes {
                        group,
                        positions_by_file,
                    })
                }
            })
            .collect();
        let collected_groups: Vec<GroupCollectedDeletes> = futures::stream::iter(group_futures)
            .buffered(options.max_concurrent_file_groups)
            .try_collect()
            .await?;

        let mut replaced_keys: HashSet<DeleteEntryKey> = HashSet::new();
        let mut rewritten_files_count: usize = 0;
        let mut rewritten_bytes_count: u64 = 0;
        for item in &collected_groups {
            for entry in &item.group.entries {
                if replaced_keys.insert(entry.key.clone()) {
                    rewritten_files_count += 1;
                    rewritten_bytes_count = rewritten_bytes_count
                        .checked_add(entry.size_bytes)
                        .ok_or_else(|| {
                            DataFusionError::Execution(
                                "Rewritten delete byte count overflow".into(),
                            )
                        })?;
                }
            }
        }

        let mut staged_files: Vec<(String, Vec<u8>)> = Vec::new();
        let mut staged_bytes: usize = 0;
        let mut added_entries: Vec<AddedDeleteEntry> = Vec::new();
        let mut changed_partitions: HashSet<PartitionKey> = HashSet::new();

        if metadata.format_version == FormatVersion::V3 {
            // Merge output DVs per (partition, referenced_data_file), including any unselected
            // existing live Puffin DV for the same data file so V3 never retains duplicate DVs.
            struct PartitionDvState {
                spec_id: i32,
                partition: Vec<Option<Literal>>,
                by_file: BTreeMap<String, (RoaringTreemap, i64)>,
            }
            let mut by_partition: Vec<(PartitionKey, PartitionDvState)> = Vec::new();
            let mut partition_index: HashMap<PartitionKey, usize> = HashMap::new();
            for item in collected_groups {
                changed_partitions.insert(item.group.partition_key.clone());
                let idx = match partition_index.get(&item.group.partition_key).copied() {
                    Some(idx) => idx,
                    None => {
                        let idx = by_partition.len();
                        partition_index.insert(item.group.partition_key.clone(), idx);
                        by_partition.push((
                            item.group.partition_key,
                            PartitionDvState {
                                spec_id: item.group.spec_id,
                                partition: item.group.partition,
                                by_file: BTreeMap::new(),
                            },
                        ));
                        idx
                    }
                };
                let state = &mut by_partition[idx].1;
                for (file_path, positions) in item.positions_by_file {
                    if positions.is_empty() {
                        continue;
                    }
                    let entry = state.by_file.entry(file_path).or_insert_with(|| {
                        (RoaringTreemap::new(), item.group.max_data_sequence_number)
                    });
                    entry.0 |= positions;
                    entry.1 = entry.1.max(item.group.max_data_sequence_number);
                }
            }

            let puffin_target = usize::try_from(options.write_max_file_size).unwrap_or(usize::MAX);
            for (pkey, mut state) in by_partition {
                if let Some(existing_dvs) = all_live_puffin_by_partition.get(&pkey) {
                    for dv_entry in existing_dvs {
                        if replaced_keys.contains(&dv_entry.key) {
                            continue;
                        }
                        let Some(target_path) = dv_entry.data_file.referenced_data_file.as_deref()
                        else {
                            continue;
                        };
                        let Some((combined, max_seq)) = state.by_file.get_mut(target_path) else {
                            continue;
                        };
                        if let Some(live_file) = live_data_files
                            .get(&pkey)
                            .and_then(|files| files.get(target_path))
                            && live_file.sequence_number <= dv_entry.data_sequence_number
                        {
                            let PositionDeleteFile::DeletionVector {
                                path,
                                range,
                                cardinality,
                            } = PositionDeleteFile::try_from(&dv_entry.data_file)?
                            else {
                                return exec_err!("Expected deletion vector descriptor");
                            };
                            *combined |=
                                read_deletion_vector(store, &path, range, cardinality).await?;
                        }
                        *max_seq = (*max_seq).max(dv_entry.data_sequence_number);
                        replaced_keys.insert(dv_entry.key.clone());
                        rewritten_files_count += 1;
                        rewritten_bytes_count = rewritten_bytes_count
                            .checked_add(dv_entry.size_bytes)
                            .ok_or_else(|| {
                                DataFusionError::Execution(
                                    "Rewritten delete byte count overflow".into(),
                                )
                            })?;
                    }
                }

                let mut vectors = Vec::with_capacity(state.by_file.len());
                let mut seq_by_file = HashMap::with_capacity(state.by_file.len());
                for (file_path, (positions, max_seq)) in state.by_file {
                    if positions.is_empty() {
                        continue;
                    }
                    if let Some(live_file) = live_data_files
                        .get(&pkey)
                        .and_then(|files| files.get(&file_path))
                        && positions
                            .max()
                            .is_some_and(|pos| pos >= live_file.record_count)
                    {
                        return exec_err!(
                            "Iceberg deletion vector position exceeds the data file row count: {file_path}"
                        );
                    }
                    seq_by_file.insert(file_path.clone(), max_seq);
                    vectors.push(DeletionVector {
                        referenced_data_file: file_path,
                        partition_spec_id: state.spec_id,
                        partition: state.partition.clone(),
                        positions,
                    });
                }
                if vectors.is_empty() {
                    continue;
                }
                let encoded = encode_deletion_vectors(&data_url, vectors, puffin_target)?;
                for puffin_file in encoded {
                    reserve_staged_bytes(&mut staged_bytes, puffin_file.bytes.len())?;
                    staged_files.push((puffin_file.file_path, puffin_file.bytes));
                    for df in puffin_file.entries {
                        let ref_path = df.referenced_data_file.as_deref().unwrap_or_default();
                        let data_sequence_number = seq_by_file.get(ref_path).copied().unwrap_or(0);
                        added_entries.push(AddedDeleteEntry {
                            data_file: df,
                            data_sequence_number,
                        });
                    }
                }
            }
        } else {
            for item in collected_groups {
                changed_partitions.insert(item.group.partition_key.clone());
                if item.positions_by_file.is_empty() {
                    continue;
                }
                let group_written = encode_v2_position_delete_files(
                    &data_url,
                    item.group.spec_id,
                    &item.group.partition,
                    &item.positions_by_file,
                    granularity,
                    options.write_max_file_size,
                    &parquet_properties,
                )
                .await?;
                for (file_path, bytes, df) in group_written {
                    reserve_staged_bytes(&mut staged_bytes, bytes.len())?;
                    staged_files.push((file_path, bytes));
                    added_entries.push(AddedDeleteEntry {
                        data_file: df,
                        data_sequence_number: item.group.max_data_sequence_number,
                    });
                }
            }
        }

        let added_files_count = added_entries.len();
        let added_bytes_count = added_entries.iter().try_fold(0u64, |acc, item| {
            acc.checked_add(delete_entry_size(&item.data_file)?)
                .ok_or_else(|| {
                    DataFusionError::Execution("Added delete byte count overflow".into())
                })
        })?;
        let added_position_deletes = added_entries.iter().try_fold(0u64, |acc, item| {
            acc.checked_add(item.data_file.record_count).ok_or_else(|| {
                DataFusionError::Execution("Added position delete count overflow".into())
            })
        })?;

        let snapshot_id = crate::utils::snapshot_id::generate_snapshot_id();
        let sequence_number = metadata
            .last_sequence_number
            .checked_add(1)
            .ok_or_else(|| DataFusionError::Execution("Iceberg sequence number overflow".into()))?;

        let mut removed_pos_delete_files: usize = 0;
        let mut removed_dvs: usize = 0;
        let mut removed_position_deletes: u64 = 0;
        let mut final_delete_manifests: Vec<ManifestFile> = Vec::new();

        for (descriptor, manifest_metadata, entries) in loaded_delete_manifests {
            let has_replaced = entries.iter().enumerate().any(|(ordinal, entry)| {
                EntrySelection::live().matches(entry)
                    && replaced_keys.contains(&DeleteEntryKey {
                        manifest_path: descriptor.manifest_path.clone(),
                        manifest_ordinal: ordinal,
                    })
            });
            if !has_replaced {
                final_delete_manifests.push(descriptor);
                continue;
            }

            let mut writer = ManifestWriter::new(Some(snapshot_id), None, manifest_metadata);
            for (ordinal, entry) in entries.into_iter().enumerate() {
                if !EntrySelection::live().matches(&entry) {
                    continue;
                }
                let key = DeleteEntryKey {
                    manifest_path: descriptor.manifest_path.clone(),
                    manifest_ordinal: ordinal,
                };
                if replaced_keys.contains(&key) {
                    if entry.data_file.is_deletion_vector() {
                        removed_dvs += 1;
                    } else {
                        removed_pos_delete_files += 1;
                    }
                    removed_position_deletes = removed_position_deletes
                        .checked_add(entry.data_file.record_count)
                        .ok_or_else(|| {
                            DataFusionError::Execution(
                                "Removed position delete count overflow".into(),
                            )
                        })?;
                    writer
                        .add_deleted_entry(entry)
                        .map_err(DataFusionError::Execution)?;
                } else {
                    writer
                        .add_existing_entry(entry)
                        .map_err(DataFusionError::Execution)?;
                }
            }
            let bytes = writer
                .to_avro_bytes_v2()
                .map_err(DataFusionError::Execution)?;
            reserve_staged_bytes(&mut staged_bytes, bytes.len())?;
            let path = format!("metadata/delete-m-{}.avro", uuid::Uuid::new_v4());
            let mut new_descriptor = writer
                .into_manifest_file(
                    table_metadata_location(table_url, &path)?,
                    sequence_number,
                    snapshot_id,
                )
                .map_err(DataFusionError::Execution)?;
            new_descriptor.manifest_length = bytes.len() as i64;
            staged_files.push((path, bytes));
            final_delete_manifests.push(new_descriptor);
        }

        let mut added_by_spec: BTreeMap<i32, Vec<AddedDeleteEntry>> = BTreeMap::new();
        for item in added_entries {
            added_by_spec
                .entry(item.data_file.partition_spec_id)
                .or_default()
                .push(item);
        }
        let mut added_pos_delete_files: usize = 0;
        let mut added_dvs: usize = 0;
        for (spec_id, entries) in added_by_spec {
            let partition_spec = (*specs_by_id.get(&spec_id).ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "Cannot write delete manifest: partition spec {spec_id} is missing"
                ))
            })?)
            .clone();
            let manifest_metadata = ManifestMetadata::new(
                Arc::new(current_schema.clone()),
                metadata.current_schema_id,
                partition_spec,
                metadata.format_version,
                ManifestContentType::Deletes,
            );
            let mut writer = ManifestWriter::new(Some(snapshot_id), None, manifest_metadata);
            for item in entries {
                if item.data_file.is_deletion_vector() {
                    added_dvs += 1;
                } else {
                    added_pos_delete_files += 1;
                }
                writer.add_entry(ManifestEntry::new(
                    ManifestStatus::Added,
                    Some(snapshot_id),
                    Some(item.data_sequence_number),
                    None,
                    item.data_file,
                ));
            }
            let bytes = writer
                .to_avro_bytes_v2()
                .map_err(DataFusionError::Execution)?;
            reserve_staged_bytes(&mut staged_bytes, bytes.len())?;
            let path = format!("metadata/delete-m-{}.avro", uuid::Uuid::new_v4());
            let mut new_descriptor = writer
                .into_manifest_file(
                    table_metadata_location(table_url, &path)?,
                    sequence_number,
                    snapshot_id,
                )
                .map_err(DataFusionError::Execution)?;
            new_descriptor.manifest_length = bytes.len() as i64;
            staged_files.push((path, bytes));
            final_delete_manifests.push(new_descriptor);
        }

        let (first_row_id, added_rows) = if metadata.format_version == FormatVersion::V3 {
            let start = metadata.next_row_id.unwrap_or(0);
            if start < 0 {
                return exec_err!("Invalid negative next-row-id in v3 table metadata");
            }
            let next = assign_parent_row_ids(&mut data_manifests, start)
                .map_err(DataFusionError::Execution)?;
            (Some(start), next - start)
        } else {
            (None, 0)
        };

        let all_manifests: Vec<ManifestFile> = data_manifests
            .into_iter()
            .chain(final_delete_manifests)
            .collect();
        let summary = build_summary(
            parent.summary(),
            &custom_snapshot_properties,
            &all_manifests,
            SummaryCounts {
                added_delete_files: added_files_count,
                added_pos_delete_files,
                added_dvs,
                added_position_deletes,
                added_bytes: added_bytes_count,
                removed_delete_files: rewritten_files_count,
                removed_pos_delete_files,
                removed_dvs,
                removed_position_deletes,
                removed_bytes: rewritten_bytes_count,
                changed_partitions: changed_partitions.len(),
            },
        )?;

        let mut list = ManifestListWriter::new();
        for manifest in all_manifests {
            list.append(manifest);
        }
        let list_path = format!("metadata/snap-{snapshot_id}-{}.avro", uuid::Uuid::new_v4());
        let list_bytes = list
            .to_bytes_with_context_and_limit(
                ManifestListWriteContext {
                    version: metadata.format_version,
                    snapshot_id,
                    parent_snapshot_id: Some(parent.snapshot_id()),
                    sequence_number,
                    first_row_id,
                },
                MAX_OUTPUT_BYTES.saturating_sub(staged_bytes),
            )
            .map_err(DataFusionError::Execution)?;
        reserve_staged_bytes(&mut staged_bytes, list_bytes.len())?;
        staged_files.push((list_path.clone(), list_bytes));

        let mut snapshot = SnapshotBuilder::new()
            .with_snapshot_id(snapshot_id)
            .with_parent_snapshot_id(parent.snapshot_id())
            .with_sequence_number(sequence_number)
            .with_schema_id(metadata.current_schema_id)
            .with_manifest_list(table_metadata_location(table_url, &list_path)?)
            .with_summary(summary);
        if let Some(first_row_id) = first_row_id {
            snapshot = snapshot
                .with_first_row_id(first_row_id)
                .with_added_rows(added_rows);
        }

        let retention = metadata
            .refs
            .get(MAIN_BRANCH)
            .map(|reference| reference.retention.clone())
            .unwrap_or(SnapshotRetention::Branch {
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
                max_ref_age_ms: None,
            });
        let requirements = vec![TableRequirement::RefSnapshotIdMatch {
            r#ref: MAIN_BRANCH.to_string(),
            snapshot_id: Some(parent.snapshot_id()),
        }];
        let updates = vec![
            TableUpdate::AddSnapshot {
                snapshot: snapshot.build().map_err(DataFusionError::Execution)?,
            },
            TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
                reference: SnapshotReference {
                    snapshot_id,
                    retention,
                },
            },
        ];

        Ok(PreparedSnapshotOperation {
            changed: true,
            requirements,
            updates,
            staged_files,
            output: build_output(
                output_schema,
                rewritten_files_count,
                added_files_count,
                rewritten_bytes_count,
                added_bytes_count,
            )?,
        })
    }
}

fn reserve_staged_bytes(used: &mut usize, add: usize) -> Result<()> {
    *used = used
        .checked_add(add)
        .filter(|total| *total <= MAX_OUTPUT_BYTES)
        .ok_or_else(|| {
            DataFusionError::Execution(
                "rewrite_position_delete_files output byte limit exceeded".into(),
            )
        })?;
    Ok(())
}

fn parse_raw_options(invocation: &LakeProcedureInvocation) -> Result<RawRewriteOptions> {
    let provided = optional_string_map(invocation, "options")?.unwrap_or_default();
    let mut options = BTreeMap::new();
    for (key, value) in provided {
        let normalized = key.to_ascii_lowercase();
        if options.insert(normalized.clone(), value).is_some() {
            return plan_err!("Duplicate rewrite_position_delete_files option '{normalized}'");
        }
    }

    const SUPPORTED: &[&str] = &[
        "target-file-size-bytes",
        "min-file-size-bytes",
        "max-file-size-bytes",
        "min-input-files",
        "rewrite-all",
        "max-file-group-size-bytes",
        "max-file-group-input-files",
        "max-concurrent-file-group-rewrites",
        "rewrite-job-order",
        "partial-progress.enabled",
        "partial-progress.max-commits",
    ];
    let unsupported: Vec<&str> = options
        .keys()
        .map(String::as_str)
        .filter(|key| !SUPPORTED.contains(key))
        .collect();
    if !unsupported.is_empty() {
        return plan_err!(
            "Cannot use options [{}], they are not supported by the action or the rewriter BIN-PACK",
            unsupported.join(", ")
        );
    }

    let rewrite_all = option_bool(&options, "rewrite-all")?.unwrap_or(false);
    let target_file_size = option_u64(&options, "target-file-size-bytes")?;
    let min_file_size = option_u64(&options, "min-file-size-bytes")?;
    let max_file_size = option_u64(&options, "max-file-size-bytes")?;
    let min_input_files =
        option_usize(&options, "min-input-files")?.unwrap_or(DEFAULT_MIN_INPUT_FILES);
    let max_file_group_size =
        option_u64(&options, "max-file-group-size-bytes")?.unwrap_or(DEFAULT_MAX_FILE_GROUP_SIZE);
    let max_file_group_input_files = option_u64(&options, "max-file-group-input-files")?
        .map(|val| usize::try_from(val).unwrap_or(usize::MAX))
        .unwrap_or(DEFAULT_MAX_FILE_GROUP_INPUT_FILES);
    let max_concurrent_file_groups = option_usize(&options, "max-concurrent-file-group-rewrites")?
        .unwrap_or(DEFAULT_MAX_CONCURRENT_FILE_GROUPS);
    let job_order = options
        .get("rewrite-job-order")
        .map(|val| RewriteJobOrder::parse(val))
        .transpose()?
        .unwrap_or(RewriteJobOrder::None);
    let partial_progress_enabled =
        option_bool(&options, "partial-progress.enabled")?.unwrap_or(false);
    let partial_progress_max_commits = option_usize(&options, "partial-progress.max-commits")?
        .unwrap_or(DEFAULT_PARTIAL_PROGRESS_MAX_COMMITS);

    if min_input_files == 0 {
        return plan_err!("'min-input-files' is set to 0, must be > 0");
    }
    if max_file_group_size == 0 {
        return plan_err!("'max-file-group-size-bytes' is set to 0, must be > 0");
    }
    if max_file_group_input_files == 0 {
        return plan_err!("'max-file-group-input-files' is set to 0, must be > 0");
    }
    if max_concurrent_file_groups == 0 {
        return plan_err!("'max-concurrent-file-group-rewrites' is set to 0, must be >= 1");
    }
    if partial_progress_enabled {
        if partial_progress_max_commits == 0 {
            return plan_err!(
                "'partial-progress.max-commits' must be > 0 when partial-progress.enabled is true"
            );
        }
        return not_impl_err!(
            "rewrite_position_delete_files option 'partial-progress.enabled=true' is not implemented yet"
        );
    }

    Ok(RawRewriteOptions {
        rewrite_all,
        target_file_size,
        min_file_size,
        max_file_size,
        min_input_files,
        max_file_group_size,
        max_file_group_input_files,
        max_concurrent_file_groups,
        job_order,
        partial_progress_enabled,
    })
}

fn resolve_options(
    raw: &RawRewriteOptions,
    table_properties: &HashMap<String, String>,
) -> Result<ResolvedRewriteOptions> {
    let _ = raw.partial_progress_enabled;
    let target_file_size = match raw.target_file_size {
        Some(target) => target,
        None => match table_properties.get(TARGET_FILE_SIZE_PROPERTY) {
            Some(value) => value.parse::<u64>().map_err(|error| {
                DataFusionError::Plan(format!(
                    "Invalid table property '{TARGET_FILE_SIZE_PROPERTY}={value}': {error}"
                ))
            })?,
            None => DEFAULT_TARGET_FILE_SIZE,
        },
    };
    if target_file_size == 0 {
        return plan_err!("'target-file-size-bytes' is set to 0, must be > 0");
    }
    let min_file_size = raw
        .min_file_size
        .unwrap_or_else(|| ((u128::from(target_file_size) * 75) / 100) as u64);
    let max_file_size = raw.max_file_size.unwrap_or_else(|| {
        ((u128::from(target_file_size) * 180) / 100).min(u128::from(u64::MAX)) as u64
    });
    if min_file_size >= target_file_size || target_file_size >= max_file_size {
        return plan_err!(
            "Invalid rewrite_position_delete_files sizing options: min-file-size-bytes ({min_file_size}) must be < target-file-size-bytes ({target_file_size}), and target-file-size-bytes ({target_file_size}) must be < max-file-size-bytes ({max_file_size})"
        );
    }
    let write_max_file_size =
        target_file_size.saturating_add((max_file_size - target_file_size) / 2);

    Ok(ResolvedRewriteOptions {
        rewrite_all: raw.rewrite_all,
        target_file_size,
        min_file_size,
        max_file_size,
        write_max_file_size,
        min_input_files: raw.min_input_files,
        max_file_group_size: raw.max_file_group_size,
        max_file_group_input_files: raw.max_file_group_input_files,
        max_concurrent_file_groups: raw.max_concurrent_file_groups,
        job_order: raw.job_order,
    })
}

fn validate_v2_delete_format(properties: &HashMap<String, String>) -> Result<()> {
    let format = properties
        .get(DELETE_FORMAT_PROPERTY)
        .or_else(|| properties.get(TABLE_FORMAT_PROPERTY))
        .map(String::as_str)
        .unwrap_or("parquet");
    if !format.eq_ignore_ascii_case("parquet") {
        return not_impl_err!(
            "rewrite_position_delete_files supports only Parquet v2 position delete files, got '{format}'"
        );
    }
    Ok(())
}

fn delete_parquet_properties(properties: &HashMap<String, String>) -> Result<WriterProperties> {
    let mut effective = properties.clone();
    if let Some(codec) = properties.get(DELETE_PARQUET_COMPRESSION_CODEC_PROPERTY) {
        effective.insert(
            PARQUET_COMPRESSION_CODEC_PROPERTY.to_string(),
            codec.clone(),
        );
    }
    if let Some(level) = properties.get(DELETE_PARQUET_COMPRESSION_LEVEL_PROPERTY) {
        effective.insert(
            PARQUET_COMPRESSION_LEVEL_PROPERTY.to_string(),
            level.clone(),
        );
    }
    IcebergWriterExecOptions::default().parquet_properties(&effective)
}

fn delete_entry_size(file: &DataFile) -> Result<u64> {
    match file.content_size_in_bytes {
        Some(size) => u64::try_from(size).map_err(|_| {
            DataFusionError::Execution("Negative delete content_size_in_bytes".into())
        }),
        None => Ok(file.file_size_in_bytes),
    }
}

struct PartitionDeleteBucket {
    partition_key: PartitionKey,
    spec_id: i32,
    partition: Vec<Option<Literal>>,
    entries: Vec<CandidateDeleteEntry>,
}

fn select_delete_groups(
    candidates: Vec<CandidateDeleteEntry>,
    options: &ResolvedRewriteOptions,
) -> Result<Vec<PlannedDeleteGroup>> {
    let mut partitions: Vec<PartitionDeleteBucket> = Vec::new();
    let mut partition_indices: HashMap<PartitionKey, usize> = HashMap::new();

    for entry in candidates {
        if !options.rewrite_all
            && entry.size_bytes >= options.min_file_size
            && entry.size_bytes <= options.max_file_size
        {
            continue;
        }
        let spec_id = entry.data_file.partition_spec_id;
        let pkey = PartitionKey::new(spec_id, &entry.data_file.partition);
        let idx = match partition_indices.get(&pkey).copied() {
            Some(idx) => idx,
            None => {
                let idx = partitions.len();
                partition_indices.insert(pkey.clone(), idx);
                partitions.push(PartitionDeleteBucket {
                    partition_key: pkey,
                    spec_id,
                    partition: entry.data_file.partition.clone(),
                    entries: Vec::new(),
                });
                idx
            }
        };
        partitions[idx].entries.push(entry);
    }

    let mut selected = Vec::new();
    for bucket in partitions {
        let packed_bins = pack_partition_entries(
            bucket.entries,
            options.max_file_group_size,
            options.max_file_group_input_files,
        )?;
        for bin in packed_bins {
            if bin.is_empty() {
                continue;
            }
            let input_bytes = bin.iter().try_fold(0u64, |acc, item| {
                acc.checked_add(item.size_bytes).ok_or_else(|| {
                    DataFusionError::Execution(
                        "rewrite_position_delete_files group byte count overflow".into(),
                    )
                })
            })?;
            let enough_input_files = bin.len() > 1 && bin.len() >= options.min_input_files;
            let enough_content = bin.len() > 1 && input_bytes > options.target_file_size;
            let too_much_content = input_bytes > options.max_file_size;
            if !(options.rewrite_all || enough_input_files || enough_content || too_much_content) {
                continue;
            }
            if let Some(unsupported) = bin.iter().find(|item| {
                !matches!(
                    item.data_file.file_format,
                    DataFileFormat::Parquet | DataFileFormat::Puffin
                )
            }) {
                return not_impl_err!(
                    "rewrite_position_delete_files supports only Parquet position delete files and Puffin deletion vectors, got {:?}",
                    unsupported.data_file.file_format
                );
            }
            let max_data_sequence_number = bin
                .iter()
                .map(|item| item.data_sequence_number)
                .max()
                .unwrap_or(0);
            selected.push(PlannedDeleteGroup {
                partition_key: bucket.partition_key.clone(),
                spec_id: bucket.spec_id,
                partition: bucket.partition.clone(),
                entries: bin,
                input_bytes,
                max_data_sequence_number,
            });
        }
    }

    match options.job_order {
        RewriteJobOrder::None => {}
        RewriteJobOrder::BytesAsc => {
            selected.sort_by_key(|a| a.input_bytes);
        }
        RewriteJobOrder::BytesDesc => {
            selected.sort_by_key(|a| std::cmp::Reverse(a.input_bytes));
        }
        RewriteJobOrder::FilesAsc => {
            selected.sort_by_key(|a| a.entries.len());
        }
        RewriteJobOrder::FilesDesc => {
            selected.sort_by_key(|a| std::cmp::Reverse(a.entries.len()));
        }
    }
    Ok(selected)
}

fn pack_partition_entries(
    entries: Vec<CandidateDeleteEntry>,
    max_group_size: u64,
    max_group_input_files: usize,
) -> Result<Vec<Vec<CandidateDeleteEntry>>> {
    let mut completed = Vec::new();
    let mut current_bin: Vec<CandidateDeleteEntry> = Vec::new();
    let mut current_weight: u64 = 0;

    for entry in entries {
        let can_fit = !current_bin.is_empty()
            && current_bin.len() < max_group_input_files
            && current_weight
                .checked_add(entry.size_bytes)
                .is_some_and(|sum| sum <= max_group_size);
        if can_fit {
            current_weight += entry.size_bytes;
            current_bin.push(entry);
        } else {
            if !current_bin.is_empty() {
                completed.push(std::mem::take(&mut current_bin));
            }
            current_weight = entry.size_bytes;
            current_bin.push(entry);
        }
    }
    if !current_bin.is_empty() {
        completed.push(current_bin);
    }
    Ok(completed)
}

async fn collect_group_positions(
    store_ctx: &StoreContext,
    group: &PlannedDeleteGroup,
    live_in_partition: Option<&HashMap<String, LiveDataFile>>,
    format_version: FormatVersion,
) -> Result<BTreeMap<String, RoaringTreemap>> {
    let mut positions_by_file: BTreeMap<String, RoaringTreemap> = BTreeMap::new();
    let Some(live_files) = live_in_partition else {
        // Every delete in this partition is dangling if there are no live data files in the partition.
        // Still validate non-null `row` structs when rewriting to v2? No: in Iceberg, `leftsemi` join
        // against `DATA_FILES` runs BEFORE `DeleteWriter.write`, so dangling rows are discarded first!
        return Ok(positions_by_file);
    };

    for entry in &group.entries {
        match PositionDeleteFile::try_from(&entry.data_file)? {
            PositionDeleteFile::DeletionVector {
                path,
                range,
                cardinality,
            } => {
                let Some(target_path) = entry.data_file.referenced_data_file.as_deref() else {
                    return exec_err!("Deletion vector is missing referenced_data_file");
                };
                let Some(live_file) = live_files.get(target_path) else {
                    continue;
                };
                if live_file.sequence_number > entry.data_sequence_number {
                    continue;
                }
                let bitmap = read_deletion_vector(store_ctx, &path, range, cardinality).await?;
                *positions_by_file
                    .entry(target_path.to_string())
                    .or_default() |= bitmap;
            }
            PositionDeleteFile::File {
                path,
                size,
                file_format,
            } => {
                if file_format != DataFileFormat::Parquet {
                    return not_impl_err!(
                        "Unsupported Iceberg position delete file format {:?}: {path}",
                        file_format
                    );
                }
                read_parquet_position_deletes(
                    store_ctx,
                    &path,
                    size,
                    entry.data_sequence_number,
                    live_files,
                    format_version == FormatVersion::V2,
                    &mut positions_by_file,
                )
                .await?;
            }
        }
    }
    Ok(positions_by_file)
}

async fn read_parquet_position_deletes(
    store_ctx: &StoreContext,
    file_path: &str,
    file_size: u64,
    delete_sequence_number: i64,
    live_files: &HashMap<String, LiveDataFile>,
    reject_row_data: bool,
    positions_by_file: &mut BTreeMap<String, RoaringTreemap>,
) -> Result<()> {
    let (store, object_path) = store_ctx.resolve(file_path)?;
    let reader = ObjectStoreParquetReader::new(store.clone(), object_path, file_size, None);
    let builder = ParquetRecordBatchStreamBuilder::new(reader)
        .await
        .map_err(|error| DataFusionError::External(Box::new(error)))?;

    let arrow_schema = builder.schema().clone();
    let file_col_idx = find_pos_delete_column(
        &arrow_schema,
        POS_DELETE_FILE_PATH_COL,
        POS_DELETE_FILE_PATH_FIELD_ID_STR,
    )
    .ok_or_else(|| {
        DataFusionError::Execution(format!(
            "Position-delete file {file_path} is missing '{POS_DELETE_FILE_PATH_COL}' column"
        ))
    })?;
    let pos_col_idx = find_pos_delete_column(
        &arrow_schema,
        POS_DELETE_POS_COL,
        POS_DELETE_POS_FIELD_ID_STR,
    )
    .ok_or_else(|| {
        DataFusionError::Execution(format!(
            "Position-delete file {file_path} is missing '{POS_DELETE_POS_COL}' column"
        ))
    })?;
    let row_col_idx = if reject_row_data {
        find_pos_delete_column(
            &arrow_schema,
            POS_DELETE_ROW_COL,
            POS_DELETE_ROW_FIELD_ID_STR,
        )
    } else {
        None
    };

    let mut root_indices = vec![file_col_idx, pos_col_idx];
    if let Some(row_idx) = row_col_idx {
        root_indices.push(row_idx);
    }
    let mask = ProjectionMask::roots(builder.parquet_schema(), root_indices);
    let mut stream = builder
        .with_projection(mask)
        .build()
        .map_err(|error| DataFusionError::External(Box::new(error)))?;

    let projected_file_idx = 0usize;
    let projected_pos_idx = 1usize;
    let projected_row_idx = row_col_idx.map(|_| 2usize);
    // Notice `ProjectionMask::roots` preserves schema field order! Re-resolve indices on the batch schema.
    while let Some(batch) = stream
        .next()
        .await
        .transpose()
        .map_err(|error| DataFusionError::External(Box::new(error)))?
    {
        let batch_schema = batch.schema();
        let f_idx = find_pos_delete_column(
            &batch_schema,
            POS_DELETE_FILE_PATH_COL,
            POS_DELETE_FILE_PATH_FIELD_ID_STR,
        )
        .unwrap_or(projected_file_idx);
        let p_idx = find_pos_delete_column(
            &batch_schema,
            POS_DELETE_POS_COL,
            POS_DELETE_POS_FIELD_ID_STR,
        )
        .unwrap_or(projected_pos_idx);
        let r_idx = if reject_row_data {
            find_pos_delete_column(
                &batch_schema,
                POS_DELETE_ROW_COL,
                POS_DELETE_ROW_FIELD_ID_STR,
            )
            .or(projected_row_idx)
        } else {
            None
        };

        let file_col = batch.column(f_idx);
        let pos_col = batch
            .column(p_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "Position-delete file {file_path} '{POS_DELETE_POS_COL}' column must be Int64"
                ))
            })?;
        let row_col = r_idx.map(|idx| batch.column(idx));

        for row in 0..batch.num_rows() {
            if file_col.is_null(row) || pos_col.is_null(row) {
                continue;
            }
            let target_path = string_value_at(file_col.as_ref(), row, file_path)?;
            let Some(live_file) = live_files.get(target_path) else {
                continue;
            };
            if live_file.sequence_number > delete_sequence_number {
                continue;
            }
            let pos = pos_col.value(row);
            if pos < 0 {
                return plan_err!(
                    "Position-delete row index must be non-negative in {file_path}, got {pos}"
                );
            }
            if let Some(row_array) = row_col
                && !row_array.is_null(row)
            {
                return plan_err!(
                    "Cannot rewrite position deletes with row data for data file {target_path} at position {pos}"
                );
            }
            positions_by_file
                .entry(target_path.to_string())
                .or_default()
                .insert(pos as u64);
        }
    }
    Ok(())
}

fn find_pos_delete_column(schema: &Schema, name: &str, field_id: &str) -> Option<usize> {
    schema
        .fields()
        .iter()
        .position(|field| {
            field
                .metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .is_some_and(|id| id == field_id)
        })
        .or_else(|| {
            schema
                .fields()
                .iter()
                .position(|field| field.name() == name)
        })
}

fn string_value_at<'a>(array: &'a dyn Array, row: usize, file_path: &str) -> Result<&'a str> {
    if let Some(arr) = array.as_any().downcast_ref::<StringArray>() {
        return Ok(arr.value(row));
    }
    if let Some(arr) = array.as_any().downcast_ref::<LargeStringArray>() {
        return Ok(arr.value(row));
    }
    if let Some(arr) = array.as_any().downcast_ref::<StringViewArray>() {
        return Ok(arr.value(row));
    }
    exec_err!("Position-delete file {file_path} '{POS_DELETE_FILE_PATH_COL}' column is not Utf8")
}

async fn encode_v2_position_delete_files(
    data_url: &Url,
    spec_id: i32,
    partition: &[Option<Literal>],
    positions_by_file: &BTreeMap<String, RoaringTreemap>,
    granularity: PositionDeleteGranularity,
    write_max_file_size: u64,
    parquet_properties: &WriterProperties,
) -> Result<Vec<(String, Vec<u8>, DataFile)>> {
    let arrow_schema = Arc::new(position_delete_arrow_schema());
    let chunk_rows = (write_max_file_size / 32).clamp(64, 8192) as usize;
    let mut out = Vec::new();

    match granularity {
        PositionDeleteGranularity::File => {
            for (target_path, positions) in positions_by_file {
                if positions.is_empty() {
                    continue;
                }
                let mut iter = positions.iter().peekable();
                while iter.peek().is_some() {
                    let mut writer = ArrowParquetWriter::try_new(
                        arrow_schema.as_ref(),
                        parquet_properties.clone(),
                        Vec::new(),
                    )
                    .map_err(DataFusionError::Execution)?;
                    let mut file_min_pos: Option<i64> = None;
                    let mut file_max_pos: i64 = 0;

                    while iter.peek().is_some() {
                        let mut paths = Vec::with_capacity(chunk_rows);
                        let mut pos_vals = Vec::with_capacity(chunk_rows);
                        for _ in 0..chunk_rows {
                            let Some(pos) = iter.next() else {
                                break;
                            };
                            let pos_i64 = i64::try_from(pos).map_err(|_| {
                                DataFusionError::Execution(
                                    "Position delete offset exceeds i64::MAX".into(),
                                )
                            })?;
                            file_min_pos.get_or_insert(pos_i64);
                            file_max_pos = pos_i64;
                            paths.push(Some(target_path.as_str()));
                            pos_vals.push(pos_i64);
                        }
                        let batch = RecordBatch::try_new(
                            arrow_schema.clone(),
                            vec![
                                Arc::new(StringArray::from(paths)),
                                Arc::new(Int64Array::from(pos_vals)),
                            ],
                        )?;
                        writer
                            .write_batch(&batch)
                            .await
                            .map_err(DataFusionError::Execution)?;
                        if writer.estimated_size() >= write_max_file_size && iter.peek().is_some() {
                            break;
                        }
                    }

                    out.push(
                        finish_v2_delete_parquet(
                            data_url,
                            spec_id,
                            partition,
                            writer,
                            Some((
                                target_path.as_str(),
                                file_min_pos.unwrap_or(0),
                                file_max_pos,
                            )),
                        )
                        .await?,
                    );
                }
            }
        }
        PositionDeleteGranularity::Partition => {
            let mut all_rows = Vec::new();
            for (path, positions) in positions_by_file {
                for pos in positions {
                    let pos_i64 = i64::try_from(pos).map_err(|_| {
                        DataFusionError::Execution("Position delete offset exceeds i64::MAX".into())
                    })?;
                    all_rows.push((path.as_str(), pos_i64));
                }
            }
            let mut offset = 0usize;
            while offset < all_rows.len() {
                let mut writer = ArrowParquetWriter::try_new(
                    arrow_schema.as_ref(),
                    parquet_properties.clone(),
                    Vec::new(),
                )
                .map_err(DataFusionError::Execution)?;
                let mut single_file: Option<&str> = None;
                let mut multiple_files = false;
                let mut min_pos: Option<i64> = None;
                let mut max_pos: i64 = 0;

                while offset < all_rows.len() {
                    let end = (offset + chunk_rows).min(all_rows.len());
                    let slice = &all_rows[offset..end];
                    offset = end;

                    let mut paths = Vec::with_capacity(slice.len());
                    let mut pos_vals = Vec::with_capacity(slice.len());
                    for &(path, pos_i64) in slice {
                        match single_file {
                            None => single_file = Some(path),
                            Some(prev) if prev != path => multiple_files = true,
                            Some(_) => {}
                        }
                        min_pos.get_or_insert(pos_i64);
                        max_pos = pos_i64;
                        paths.push(Some(path));
                        pos_vals.push(pos_i64);
                    }
                    let batch = RecordBatch::try_new(
                        arrow_schema.clone(),
                        vec![
                            Arc::new(StringArray::from(paths)),
                            Arc::new(Int64Array::from(pos_vals)),
                        ],
                    )?;
                    writer
                        .write_batch(&batch)
                        .await
                        .map_err(DataFusionError::Execution)?;
                    if writer.estimated_size() >= write_max_file_size && offset < all_rows.len() {
                        break;
                    }
                }

                let single_ref = if !multiple_files {
                    single_file.map(|path| (path, min_pos.unwrap_or(0), max_pos))
                } else {
                    None
                };
                out.push(
                    finish_v2_delete_parquet(data_url, spec_id, partition, writer, single_ref)
                        .await?,
                );
            }
        }
    }

    Ok(out)
}

async fn finish_v2_delete_parquet(
    data_url: &Url,
    spec_id: i32,
    partition: &[Option<Literal>],
    writer: ArrowParquetWriter<Vec<u8>>,
    single_referenced: Option<(&str, i64, i64)>,
) -> Result<(String, Vec<u8>, DataFile)> {
    let (bytes, meta) = writer.close().await.map_err(DataFusionError::Execution)?;
    let relative_path = write_location::parquet_file_name("delete");
    let delete_file_path = write_location::manifest_file_path(data_url, &relative_path);
    let mut delete_file =
        DataFileWriter::new(spec_id, delete_file_path.clone(), partition.to_vec())
            .finish_without_bounds(meta)
            .map(|outcome| outcome.data_file)
            .map_err(DataFusionError::Execution)?;
    delete_file.content = DataContentType::PositionDeletes;
    delete_file.sort_order_id = None;
    delete_file.equality_ids.clear();
    delete_file.value_counts.remove(&DELETE_FILE_PATH_ID);
    delete_file.value_counts.remove(&DELETE_FILE_POS_ID);
    delete_file.null_value_counts.remove(&DELETE_FILE_PATH_ID);
    delete_file.null_value_counts.remove(&DELETE_FILE_POS_ID);

    if let Some((only_path, min_pos, max_pos)) = single_referenced {
        delete_file.referenced_data_file = Some(only_path.to_string());
        let path_datum = Datum::new(
            PrimitiveType::String,
            PrimitiveLiteral::String(only_path.to_string()),
        );
        delete_file
            .lower_bounds
            .insert(DELETE_FILE_PATH_ID, path_datum.clone());
        delete_file
            .upper_bounds
            .insert(DELETE_FILE_PATH_ID, path_datum);
        delete_file.lower_bounds.insert(
            DELETE_FILE_POS_ID,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(min_pos)),
        );
        delete_file.upper_bounds.insert(
            DELETE_FILE_POS_ID,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(max_pos)),
        );
    } else {
        delete_file.referenced_data_file = None;
    }

    let _ = SAIL_PARQUET_CREATED_BY;
    Ok((delete_file_path, bytes, delete_file))
}

fn position_delete_arrow_schema() -> Schema {
    Schema::new(vec![
        Arc::new(
            Field::new(POS_DELETE_FILE_PATH_COL, DataType::Utf8, false).with_metadata([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                POS_DELETE_FILE_PATH_FIELD_ID_STR.to_string(),
            )]),
        ),
        Arc::new(
            Field::new(POS_DELETE_POS_COL, DataType::Int64, false).with_metadata([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                POS_DELETE_POS_FIELD_ID_STR.to_string(),
            )]),
        ),
    ])
}

struct SummaryCounts {
    added_delete_files: usize,
    added_pos_delete_files: usize,
    added_dvs: usize,
    added_position_deletes: u64,
    added_bytes: u64,
    removed_delete_files: usize,
    removed_pos_delete_files: usize,
    removed_dvs: usize,
    removed_position_deletes: u64,
    removed_bytes: u64,
    changed_partitions: usize,
}

fn build_summary(
    parent_summary: &Summary,
    custom_properties: &BTreeMap<String, String>,
    manifests: &[ManifestFile],
    counts: SummaryCounts,
) -> Result<Summary> {
    let mut summary = Summary::new(Operation::Replace);
    for (key, value) in custom_properties {
        summary = summary.with_property(key, value);
    }

    if counts.added_delete_files > 0 {
        summary = summary.with_property(
            summary_keys::ADDED_DELETE_FILES,
            counts.added_delete_files.to_string(),
        );
    }
    if counts.added_pos_delete_files > 0 {
        summary = summary.with_property(
            summary_keys::ADDED_POSITION_DELETE_FILES,
            counts.added_pos_delete_files.to_string(),
        );
    }
    if counts.added_dvs > 0 {
        summary = summary.with_property(summary_keys::ADDED_DVS, counts.added_dvs.to_string());
    }
    if counts.added_position_deletes > 0 {
        summary = summary.with_property(
            summary_keys::ADDED_POSITION_DELETES,
            counts.added_position_deletes.to_string(),
        );
    }
    if counts.added_bytes > 0 {
        summary = summary.with_property("added-files-size", counts.added_bytes.to_string());
    }

    if counts.removed_delete_files > 0 {
        summary = summary.with_property(
            summary_keys::REMOVED_DELETE_FILES,
            counts.removed_delete_files.to_string(),
        );
    }
    if counts.removed_pos_delete_files > 0 {
        summary = summary.with_property(
            summary_keys::REMOVED_POSITION_DELETE_FILES,
            counts.removed_pos_delete_files.to_string(),
        );
    }
    if counts.removed_dvs > 0 {
        summary = summary.with_property(summary_keys::REMOVED_DVS, counts.removed_dvs.to_string());
    }
    if counts.removed_position_deletes > 0 {
        summary = summary.with_property(
            summary_keys::REMOVED_POSITION_DELETES,
            counts.removed_position_deletes.to_string(),
        );
    }
    if counts.removed_bytes > 0 {
        summary = summary.with_property(
            summary_keys::REMOVED_FILES_SIZE,
            counts.removed_bytes.to_string(),
        );
    }
    summary = summary.with_property(
        "changed-partition-count",
        counts.changed_partitions.to_string(),
    );

    let mut total_data_files: Option<i64> = Some(0);
    let mut total_delete_files: Option<i64> = Some(0);
    let mut total_records: Option<i64> = Some(0);
    for manifest in manifests {
        let active_files = manifest
            .added_files_count
            .zip(manifest.existing_files_count)
            .map(|(added, existing)| i64::from(added) + i64::from(existing));
        let active_rows = manifest
            .added_rows_count
            .zip(manifest.existing_rows_count)
            .map(|(added, existing)| added + existing);
        match manifest.content {
            ManifestContentType::Data => {
                total_data_files = total_data_files.zip(active_files).map(|(a, b)| a + b);
                total_records = total_records.zip(active_rows).map(|(a, b)| a + b);
            }
            ManifestContentType::Deletes => {
                total_delete_files = total_delete_files.zip(active_files).map(|(a, b)| a + b);
            }
        }
    }
    if let Some(total) = total_data_files {
        summary = summary.with_property(summary_keys::TOTAL_DATA_FILES, total.to_string());
    }
    if let Some(total) = total_delete_files {
        summary = summary.with_property(summary_keys::TOTAL_DELETE_FILES, total.to_string());
    }
    if let Some(total) = total_records {
        summary = summary.with_property(summary_keys::TOTAL_RECORDS, total.to_string());
    }
    if let Some(prev_pos_deletes) = parent_summary
        .additional_properties
        .get(summary_keys::TOTAL_POSITION_DELETES)
        .and_then(|val| val.parse::<u64>().ok())
    {
        let next = prev_pos_deletes
            .saturating_add(counts.added_position_deletes)
            .saturating_sub(counts.removed_position_deletes);
        summary = summary.with_property(summary_keys::TOTAL_POSITION_DELETES, next.to_string());
    }
    if let Some(prev_eq_deletes) = parent_summary
        .additional_properties
        .get(summary_keys::TOTAL_EQUALITY_DELETES)
    {
        summary = summary.with_property(summary_keys::TOTAL_EQUALITY_DELETES, prev_eq_deletes);
    }
    if let Some(prev_size) = parent_summary
        .additional_properties
        .get(summary_keys::TOTAL_FILES_SIZE)
        .and_then(|val| val.parse::<u64>().ok())
    {
        let next = prev_size
            .saturating_add(counts.added_bytes)
            .saturating_sub(counts.removed_bytes);
        summary = summary.with_property(summary_keys::TOTAL_FILES_SIZE, next.to_string());
    }

    Ok(summary)
}

fn build_output(
    schema: SchemaRef,
    rewritten_files: usize,
    added_files: usize,
    rewritten_bytes: u64,
    added_bytes: u64,
) -> Result<RecordBatch> {
    let rewritten_files = i32::try_from(rewritten_files).map_err(|_| {
        DataFusionError::Execution("rewritten_delete_files_count exceeds i32::MAX".into())
    })?;
    let added_files = i32::try_from(added_files).map_err(|_| {
        DataFusionError::Execution("added_delete_files_count exceeds i32::MAX".into())
    })?;
    let rewritten_bytes = i64::try_from(rewritten_bytes)
        .map_err(|_| DataFusionError::Execution("rewritten_bytes_count exceeds i64::MAX".into()))?;
    let added_bytes = i64::try_from(added_bytes)
        .map_err(|_| DataFusionError::Execution("added_bytes_count exceeds i64::MAX".into()))?;
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![rewritten_files])),
            Arc::new(Int32Array::from(vec![added_files])),
            Arc::new(Int64Array::from(vec![rewritten_bytes])),
            Arc::new(Int64Array::from(vec![added_bytes])),
        ],
    )?)
}

fn option_u64(options: &BTreeMap<String, String>, name: &str) -> Result<Option<u64>> {
    options
        .get(name)
        .map(|value| {
            value.parse::<u64>().map_err(|error| {
                DataFusionError::Plan(format!(
                    "Invalid rewrite_position_delete_files option '{name}={value}': {error}"
                ))
            })
        })
        .transpose()
}

fn option_usize(options: &BTreeMap<String, String>, name: &str) -> Result<Option<usize>> {
    option_u64(options, name)?
        .map(|val| {
            usize::try_from(val).map_err(|error| {
                DataFusionError::Plan(format!(
                    "Invalid rewrite_position_delete_files option '{name}': {error}"
                ))
            })
        })
        .transpose()
}

fn option_bool(options: &BTreeMap<String, String>, name: &str) -> Result<Option<bool>> {
    options
        .get(name)
        .map(|value| match value.to_ascii_lowercase().as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => plan_err!(
                "Invalid rewrite_position_delete_files option '{name}={value}': expected boolean"
            ),
        })
        .transpose()
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use sail_common_datafusion::lakeprocedure::LakeProcedureValue;

    use super::*;
    use crate::procedure::descriptor::IcebergProcedureType;

    fn make_invocation(options: Option<Vec<(&str, &str)>>) -> LakeProcedureInvocation {
        let procedure = IcebergProcedureType::RewritePositionDeleteFiles
            .descriptor()
            .expect("descriptor");
        let options_arg = match options {
            Some(opts) => LakeProcedureValue::StringMap(
                opts.into_iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
            ),
            None => LakeProcedureValue::Null,
        };
        LakeProcedureInvocation {
            procedure,
            arguments: vec![
                LakeProcedureValue::Utf8("t".to_string()),
                options_arg,
                LakeProcedureValue::Null,
            ],
        }
    }

    fn candidate(
        ordinal: usize,
        size_bytes: u64,
        spec_id: i32,
        partition: Vec<Option<Literal>>,
        seq: i64,
    ) -> CandidateDeleteEntry {
        CandidateDeleteEntry {
            key: DeleteEntryKey {
                manifest_path: "metadata/m0.avro".to_string(),
                manifest_ordinal: ordinal,
            },
            data_file: DataFile {
                content: DataContentType::PositionDeletes,
                file_path: format!("file:///table/data/del-{ordinal}.parquet"),
                file_format: DataFileFormat::Parquet,
                partition,
                record_count: 10,
                file_size_in_bytes: size_bytes,
                column_sizes: Default::default(),
                value_counts: Default::default(),
                null_value_counts: Default::default(),
                nan_value_counts: Default::default(),
                lower_bounds: Default::default(),
                upper_bounds: Default::default(),
                block_size_in_bytes: None,
                key_metadata: None,
                split_offsets: vec![],
                equality_ids: vec![],
                sort_order_id: None,
                first_row_id: None,
                partition_spec_id: spec_id,
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
            size_bytes,
            data_sequence_number: seq,
        }
    }

    #[test]
    fn rejects_unknown_and_invalid_options() {
        let inv = make_invocation(Some(vec![("foo", "bar")]));
        let err = parse_raw_options(&inv).expect_err("unknown option must fail");
        assert!(
            err.to_string()
                .contains("Cannot use options [foo], they are not supported by the action or the rewriter BIN-PACK"),
            "unexpected error: {err}"
        );

        let inv_order = make_invocation(Some(vec![("rewrite-job-order", "foo")]));
        let err = parse_raw_options(&inv_order).expect_err("bad job order");
        assert!(
            err.to_string()
                .contains("Invalid rewrite job order name: foo")
        );

        let inv_sizing = make_invocation(Some(vec![
            ("target-file-size-bytes", "100"),
            ("min-file-size-bytes", "100"),
        ]));
        let raw = parse_raw_options(&inv_sizing).expect("raw");
        assert!(resolve_options(&raw, &HashMap::new()).is_err());
    }

    #[test]
    fn uses_delete_target_file_size_default_and_table_property() {
        let inv = make_invocation(None);
        let raw = parse_raw_options(&inv).expect("raw");
        let resolved = resolve_options(&raw, &HashMap::new()).expect("resolved");
        assert_eq!(resolved.target_file_size, 64 * 1024 * 1024);
        assert_eq!(resolved.min_file_size, 48 * 1024 * 1024);

        let mut props = HashMap::new();
        props.insert(TARGET_FILE_SIZE_PROPERTY.to_string(), "1000".to_string());
        let resolved_from_prop = resolve_options(&raw, &props).expect("resolved from prop");
        assert_eq!(resolved_from_prop.target_file_size, 1000);
        assert_eq!(resolved_from_prop.min_file_size, 750);
        assert_eq!(resolved_from_prop.max_file_size, 1800);
        assert_eq!(resolved_from_prop.write_max_file_size, 1400);
    }

    #[test]
    fn groups_by_partition_splits_by_max_group_size_and_orders_jobs() {
        let inv = make_invocation(Some(vec![
            ("rewrite-all", "true"),
            ("max-file-group-size-bytes", "25"),
            ("rewrite-job-order", "bytes-desc"),
        ]));
        let raw = parse_raw_options(&inv).expect("raw");
        let opts = resolve_options(&raw, &HashMap::new()).expect("opts");

        let p0 = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(0)))];
        let p1 = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(1)))];
        let entries = vec![
            candidate(0, 10, 0, p0.clone(), 2),
            candidate(1, 12, 0, p0.clone(), 5),
            candidate(2, 15, 0, p0, 3),
            candidate(3, 50, 0, p1, 7),
        ];
        let groups = select_delete_groups(entries, &opts).expect("groups");
        assert_eq!(groups.len(), 3);
        assert_eq!(groups[0].input_bytes, 50);
        assert_eq!(groups[0].max_data_sequence_number, 7);
        assert_eq!(groups[1].input_bytes, 22);
        assert_eq!(groups[1].max_data_sequence_number, 5);
        assert_eq!(groups[2].input_bytes, 15);
        assert_eq!(groups[2].max_data_sequence_number, 3);
    }
}
