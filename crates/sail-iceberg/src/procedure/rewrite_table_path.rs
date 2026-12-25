// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};

use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use datafusion::arrow::array::{
    Array, Int32Array, Int64Array, LargeStringArray, RecordBatch, StringArray, StringBuilder,
    StringViewArray,
};
use datafusion::common::{DataFusionError, Result, exec_err, not_impl_err, plan_err};
use datafusion::execution::TaskContext;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use parquet::file::properties::WriterProperties;
use sail_common_datafusion::catalog::LakehouseExecutionContext;
use sail_common_datafusion::catalog::iceberg::strip_trailing_slashes;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakeprocedure::LakeProcedureInvocation;
use url::Url;
use uuid::Uuid;

use super::arguments::{optional_bool, optional_string, required_string};
use super::manifest::{
    MAX_ENTRIES, MAX_INPUT_BYTES, MAX_OUTPUT_BYTES, decode_all_entries, missing_counts,
    populate_counts, read_manifest_bytes,
};
use super::table::ProcedureTable;
use crate::catalog_support::commit::{CatalogTableInfo, IcebergCatalogCommitCoordinator};
use crate::io::puffin::{PUFFIN_MAGIC, append_puffin_footer};
use crate::io::{
    DEFAULT_MANIFEST_FETCH_CONCURRENCY, ManifestReadBudget, StoreContext,
    load_snapshot_manifest_list_with_budget,
};
use crate::lake_source::{
    catalog_managed_iceberg_from_properties, metadata_location_from_properties,
    resolve_iceberg_metadata_location,
};
use crate::spec::manifest_list::{ManifestListWriteContext, ManifestListWriter};
use crate::spec::{
    DataContentType, DataFile, DataFileFormat, Datum, FormatVersion, ManifestContentType,
    ManifestEntry, ManifestFile, ManifestMetadata, ManifestStatus, ManifestWriter,
    PrimitiveLiteral, PrimitiveType, Snapshot, TableMetadata,
};
use crate::table::metadata_loader::{
    decode_metadata_file, encode_metadata_file, table_metadata_location,
};

const FILE_SEPARATOR: &str = "/";
const RESULT_LOCATION: &str = "file-list";
const NOT_APPLICABLE: &str = "N/A";

const OBJECT_STORE_PATH_PROPERTY: &str = "write.object-storage.path";
const WRITE_FOLDER_STORAGE_LOCATION_PROPERTY: &str = "write.folder-storage.path";
const WRITE_DATA_LOCATION_PROPERTY: &str = "write.data.path";
const WRITE_METADATA_LOCATION_PROPERTY: &str = "write.metadata.path";

const POS_DELETE_FILE_PATH_COL: &str = "file_path";
const POS_DELETE_POS_COL: &str = "pos";
const POS_DELETE_ROW_COL: &str = "row";
// Reserved Iceberg metadata field IDs: file_path = i32::MAX - 101, pos = i32::MAX - 102,
// row = i32::MAX - 103.
const POS_DELETE_FILE_PATH_FIELD_ID: i32 = 2147483546;
const POS_DELETE_FILE_PATH_FIELD_ID_STR: &str = "2147483546";
const POS_DELETE_POS_FIELD_ID_STR: &str = "2147483545";
const POS_DELETE_ROW_FIELD_ID_STR: &str = "2147483544";

const PUFFIN_FLAG_FOOTER_COMPRESSED: u32 = 1;

enum CachedDeleteManifest {
    Decoded(ManifestMetadata, Vec<ManifestEntry>),
    Encoded(Bytes, usize),
}

struct PayloadBudget {
    remaining_input_bytes: Mutex<u64>,
    max_output_bytes: usize,
}

impl PayloadBudget {
    fn new(max_input_bytes: u64, max_output_bytes: usize) -> Self {
        Self {
            remaining_input_bytes: Mutex::new(max_input_bytes),
            max_output_bytes,
        }
    }

    fn consume_input(&self, bytes: u64) -> Result<()> {
        let mut remaining = self
            .remaining_input_bytes
            .lock()
            .map_err(|_| DataFusionError::Execution("Payload budget lock poisoned".into()))?;
        *remaining = remaining.checked_sub(bytes).ok_or_else(|| {
            DataFusionError::Execution("Delete file input byte limit exceeded".into())
        })?;
        Ok(())
    }

    fn check_output(&self, bytes: usize) -> Result<()> {
        if bytes > self.max_output_bytes {
            return exec_err!("Delete file output byte limit exceeded");
        }
        Ok(())
    }
}

struct RewriteTablePathArgs {
    source_prefix: String,
    target_prefix: String,
    start_version: Option<String>,
    end_version: Option<String>,
    staging_location: Option<String>,
    create_file_list: bool,
}

impl RewriteTablePathArgs {
    fn from_invocation(invocation: &LakeProcedureInvocation) -> Result<Self> {
        let source_prefix = required_string(invocation, "source_prefix")?;
        if source_prefix.is_empty() {
            return plan_err!("Source prefix('{source_prefix}') cannot be empty.");
        }
        let target_prefix = required_string(invocation, "target_prefix")?;
        if target_prefix.is_empty() {
            return plan_err!("Target prefix('{target_prefix}') cannot be empty.");
        }
        if maybe_append_file_separator(&source_prefix)
            == maybe_append_file_separator(&target_prefix)
        {
            return plan_err!(
                "Source prefix cannot be the same as target prefix ({source_prefix})"
            );
        }
        let start_version = optional_string(invocation, "start_version")?;
        if let Some(version) = &start_version
            && version.trim().is_empty()
        {
            return plan_err!("Start version('{version}') cannot be empty.");
        }
        let end_version = optional_string(invocation, "end_version")?;
        if let Some(version) = &end_version
            && version.trim().is_empty()
        {
            return plan_err!("End version('{version}') cannot be empty.");
        }
        let staging_location = optional_string(invocation, "staging_location")?;
        if let Some(location) = &staging_location
            && location.is_empty()
        {
            return plan_err!("Staging location('{location}') cannot be empty.");
        }
        let create_file_list = optional_bool(invocation, "create_file_list")?.unwrap_or(true);
        Ok(Self {
            source_prefix,
            target_prefix,
            start_version,
            end_version,
            staging_location,
            create_file_list,
        })
    }
}

pub(super) async fn execute(
    ctx: &TaskContext,
    table: &ProcedureTable,
    table_url: &Url,
    invocation: &LakeProcedureInvocation,
) -> Result<RecordBatch> {
    let args = RewriteTablePathArgs::from_invocation(invocation)?;
    let base_store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let store = StoreContext::new(base_store, table_url)?
        .with_registry(Arc::clone(&ctx.runtime_env().object_store_registry))
        .with_runtime(ctx.try_runtime_handle());

    let (current_metadata_location, current_metadata, table_url, store) =
        load_current_metadata_with_location(ctx, store, table_url, table).await?;
    let table_url = &table_url;

    if !current_metadata.encryption_keys.is_empty()
        || current_metadata
            .snapshots
            .iter()
            .any(|snapshot| snapshot.key_id.is_some())
    {
        return plan_err!("Cannot rewrite table paths for encrypted tables");
    }

    let end_version_path = match &args.end_version {
        Some(version) => {
            validate_version(
                ctx,
                &store,
                &current_metadata_location,
                &current_metadata,
                version,
            )
            .await?
        }
        None => current_metadata_location.clone(),
    };
    let start_version_path = match &args.start_version {
        Some(version) => Some(
            validate_version(
                ctx,
                &store,
                &current_metadata_location,
                &current_metadata,
                version,
            )
            .await?,
        ),
        None => None,
    };

    let staging_dir = match &args.staging_location {
        Some(location) => maybe_append_file_separator(location),
        None => {
            let metadata_dir = metadata_directory(&current_metadata_location)?;
            format!(
                "{metadata_dir}copy-table-staging-{}{FILE_SEPARATOR}",
                Uuid::new_v4()
            )
        }
    };

    if same_staging_and_source(
        ctx,
        &store,
        table_url,
        &args.target_prefix,
        "",
        &args.source_prefix,
    )
    .await?
    {
        return plan_err!(
            "Source prefix cannot be the same as target prefix ({})",
            args.source_prefix
        );
    }

    if staging_dir == maybe_append_file_separator(&args.source_prefix)
        || same_staging_and_source(
            ctx,
            &store,
            table_url,
            &staging_dir,
            "",
            &args.source_prefix,
        )
        .await?
    {
        return plan_err!(
            "Staging location cannot be the same as source prefix ({})",
            args.source_prefix
        );
    }

    let start_metadata = match &start_version_path {
        Some(path) => Some(read_table_metadata(ctx, &store, path).await?),
        None => None,
    };
    let end_metadata = if end_version_path == current_metadata_location {
        current_metadata
    } else {
        read_table_metadata(ctx, &store, &end_version_path).await?
    };

    if !end_metadata.encryption_keys.is_empty()
        || end_metadata
            .snapshots
            .iter()
            .any(|snapshot| snapshot.key_id.is_some())
    {
        return plan_err!("Cannot rewrite table paths for encrypted tables");
    }

    if let Some(start_path) = &start_version_path
        && (start_path == &end_version_path
            || !end_metadata
                .metadata_log
                .iter()
                .any(|entry| entry.metadata_file == *start_path))
    {
        return plan_err!(
            "Start version {} must precede end version {} in metadata log.",
            file_name(start_path),
            file_name(&end_version_path)
        );
    }

    let mut copy_plan: BTreeSet<(String, String)> = BTreeSet::new();
    let mut rewritten_statistics_paths: BTreeSet<String> = BTreeSet::new();

    // 1. Rebuild version files to staging and collect statistics paths from all rewritten versions.
    rewrite_version_files(
        ctx,
        &store,
        table_url,
        &end_metadata,
        &end_version_path,
        start_version_path.as_deref(),
        &args.source_prefix,
        &args.target_prefix,
        &staging_dir,
        &mut copy_plan,
        &mut rewritten_statistics_paths,
    )
    .await?;

    let start_sequence_number = start_metadata
        .as_ref()
        .map_or(0, |metadata| metadata.last_sequence_number);
    let start_snapshot_ids: HashSet<i64> = start_metadata
        .as_ref()
        .map(|metadata| {
            metadata
                .snapshots
                .iter()
                .map(|snapshot| snapshot.snapshot_id)
                .collect()
        })
        .unwrap_or_default();

    let valid_snapshots: Vec<&Snapshot> = end_metadata
        .snapshots
        .iter()
        .filter(|snapshot| !start_snapshot_ids.contains(&snapshot.snapshot_id))
        .collect();

    // 2. Read manifest lists of all valid snapshots in parallel and partition into newly rewritten vs reused.
    let read_budget = ManifestReadBudget::new(MAX_INPUT_BYTES, MAX_ENTRIES);
    let payload_budget = PayloadBudget::new(MAX_INPUT_BYTES, MAX_OUTPUT_BYTES);
    let mut snapshot_manifests: HashMap<i64, Vec<ManifestFile>> = HashMap::new();
    let mut manifests_to_rewrite: BTreeMap<String, ManifestFile> = BTreeMap::new();
    let mut reused_manifests: BTreeMap<String, ManifestFile> = BTreeMap::new();

    let list_futures: Vec<_> = valid_snapshots
        .iter()
        .copied()
        .filter(|snapshot| !(snapshot.manifest_list.is_empty() && snapshot.manifests.is_none()))
        .map(|snapshot| {
            let store = &store;
            let read_budget = &read_budget;
            async move {
                let manifest_list =
                    load_snapshot_manifest_list_with_budget(store, snapshot, read_budget).await?;
                Ok::<_, DataFusionError>((snapshot.snapshot_id, manifest_list.into_entries()))
            }
        })
        .collect();
    let mut loaded_manifest_lists =
        futures::stream::iter(list_futures).buffered(DEFAULT_MANIFEST_FETCH_CONCURRENCY);
    while let Some((snapshot_id, entries)) = loaded_manifest_lists.try_next().await? {
        for mf in &entries {
            if manifest_committed_after(mf, start_sequence_number, &start_snapshot_ids) {
                manifests_to_rewrite
                    .entry(mf.manifest_path.clone())
                    .or_insert_with(|| mf.clone());
            } else {
                reused_manifests
                    .entry(mf.manifest_path.clone())
                    .or_insert_with(|| mf.clone());
            }
        }
        snapshot_manifests.insert(snapshot_id, entries);
    }
    for path in manifests_to_rewrite.keys() {
        reused_manifests.remove(path);
    }

    // 3. Read delete manifests concurrently (caching them for Step 4) and rewrite distinct position delete files.
    let delete_manifest_refs: Vec<(bool, &ManifestFile)> = manifests_to_rewrite
        .values()
        .filter(|mf| mf.content == ManifestContentType::Deletes)
        .map(|mf| (true, mf))
        .chain(
            reused_manifests
                .values()
                .filter(|mf| mf.content == ManifestContentType::Deletes)
                .map(|mf| (false, mf)),
        )
        .collect();
    let delete_manifest_futures: Vec<_> = delete_manifest_refs
        .into_iter()
        .map(|(is_rewritten, mf)| {
            let store = &store;
            let read_budget = &read_budget;
            async move {
                let bytes = read_manifest_bytes(store, mf, read_budget).await?;
                let decoded = decode_all_entries(&bytes, mf, read_budget.remaining_entries()?)?;
                read_budget.consume_entries(decoded.1.len())?;
                Ok::<_, DataFusionError>((is_rewritten, mf.manifest_path.clone(), decoded, bytes))
            }
        })
        .collect();
    let mut loaded_delete_manifests =
        futures::stream::iter(delete_manifest_futures).buffered(DEFAULT_MANIFEST_FETCH_CONCURRENCY);

    let mut cached_delete_manifests = HashMap::new();
    let mut delete_files_by_identity = HashSet::new();
    let mut physical_delete_files = BTreeMap::new();
    let mut sizing_only_delete_files = BTreeMap::new();
    while let Some((is_rewritten, manifest_path, (manifest_metadata, entries), bytes)) =
        loaded_delete_manifests.try_next().await?
    {
        for entry in &entries {
            if matches!(
                entry.status,
                ManifestStatus::Added | ManifestStatus::Existing
            ) && entry.data_file.content == DataContentType::PositionDeletes
            {
                if is_rewritten
                    && entry_committed_after(entry, start_sequence_number, &start_snapshot_ids)
                {
                    let key = (
                        entry.data_file.file_path.clone(),
                        entry.data_file.content_offset,
                        entry.data_file.content_size_in_bytes,
                    );
                    delete_files_by_identity.insert(key);
                    physical_delete_files
                        .entry(entry.data_file.file_path.clone())
                        .or_insert(entry.data_file.file_format);
                } else {
                    sizing_only_delete_files
                        .entry(entry.data_file.file_path.clone())
                        .or_insert(entry.data_file.file_format);
                }
            }
        }
        // Retain at most one batch of decoded manifests. Further inputs stay in their
        // original Avro form, bounded by the existing byte budget and fetched once.
        let cached = if cached_delete_manifests.len() < DEFAULT_MANIFEST_FETCH_CONCURRENCY {
            CachedDeleteManifest::Decoded(manifest_metadata, entries)
        } else {
            CachedDeleteManifest::Encoded(bytes, entries.len())
        };
        cached_delete_manifests.insert(manifest_path, cached);
    }
    drop(loaded_delete_manifests);

    // Multiple DVs may share a physical file. Count each identity and stage the file once.
    let rewritten_delete_file_paths_count = i32::try_from(delete_files_by_identity.len())
        .map_err(|_| DataFusionError::Execution("Rewritten delete file count overflow".into()))?;
    drop(delete_files_by_identity);
    sizing_only_delete_files.retain(|path, _| !physical_delete_files.contains_key(path));

    let mut rewritten_delete_file_sizes: HashMap<String, u64> =
        HashMap::with_capacity(physical_delete_files.len() + sizing_only_delete_files.len());
    // Measure pre-start and reused files too, so their manifest lengths reflect the target paths.
    for (files, stage_output) in [
        (physical_delete_files, true),
        (sizing_only_delete_files, false),
    ] {
        let size_futures = files.into_iter().map(|(source_path, format)| {
            let store = &store;
            let args = &args;
            let staging_dir = &staging_dir;
            let payload_budget = &payload_budget;
            async move {
                let rewritten_size = rewrite_position_delete_file(
                    ctx,
                    store,
                    table_url,
                    &source_path,
                    format,
                    &args.source_prefix,
                    &args.target_prefix,
                    staging_dir,
                    stage_output,
                    payload_budget,
                )
                .await?;
                Ok::<_, DataFusionError>((source_path, rewritten_size))
            }
        });
        let mut sizes =
            futures::stream::iter(size_futures).buffered(DEFAULT_MANIFEST_FETCH_CONCURRENCY);
        while let Some((path, size)) = sizes.try_next().await? {
            rewritten_delete_file_sizes.insert(path, size);
        }
    }

    // 4. Rebuild manifest files to staging concurrently (and compute rewritten lengths/counts for reused manifests).
    let mut manifest_lengths: HashMap<String, i64> =
        HashMap::with_capacity(manifests_to_rewrite.len() + reused_manifests.len());
    let mut manifest_entries_for_counts: HashMap<String, Vec<ManifestEntry>> = HashMap::new();

    let rewrite_tasks: Vec<(&ManifestFile, Option<CachedDeleteManifest>, bool)> =
        manifests_to_rewrite
            .values()
            .map(|mf| {
                let cached = cached_delete_manifests.remove(&mf.manifest_path);
                let need_entries =
                    end_metadata.format_version >= FormatVersion::V2 && missing_counts(mf);
                (mf, cached, need_entries)
            })
            .collect();
    let rewrite_futures: Vec<_> = rewrite_tasks
        .into_iter()
        .map(|(mf, cached, need_entries)| {
            let store = &store;
            let start_snapshot_ids = &start_snapshot_ids;
            let args = &args;
            let staging_dir = &staging_dir;
            let rewritten_delete_file_sizes = &rewritten_delete_file_sizes;
            let read_budget = &read_budget;
            async move {
                let mut local_copy_plan = BTreeSet::new();
                let (rewritten_len, entries) = rewrite_manifest_file(
                    ctx,
                    store,
                    table_url,
                    mf,
                    cached,
                    need_entries,
                    start_sequence_number,
                    start_snapshot_ids,
                    &args.source_prefix,
                    &args.target_prefix,
                    staging_dir,
                    rewritten_delete_file_sizes,
                    true,
                    read_budget,
                    &mut local_copy_plan,
                )
                .await?;
                Ok::<_, DataFusionError>((
                    mf.manifest_path.clone(),
                    rewritten_len,
                    need_entries,
                    entries,
                    local_copy_plan,
                ))
            }
        })
        .collect();
    let mut rewritten_results =
        futures::stream::iter(rewrite_futures).buffered(DEFAULT_MANIFEST_FETCH_CONCURRENCY);
    while let Some((path, rewritten_len, need_entries, entries, local_copy_plan)) =
        rewritten_results.try_next().await?
    {
        copy_plan.extend(local_copy_plan);
        if need_entries {
            manifest_entries_for_counts.insert(path.clone(), entries);
        }
        manifest_lengths.insert(path, rewritten_len);
    }

    let reused_tasks: Vec<(&ManifestFile, Option<CachedDeleteManifest>, bool)> = reused_manifests
        .values()
        .map(|mf| {
            let cached = cached_delete_manifests.remove(&mf.manifest_path);
            let need_entries =
                end_metadata.format_version >= FormatVersion::V2 && missing_counts(mf);
            (mf, cached, need_entries)
        })
        .collect();
    let reused_futures: Vec<_> = reused_tasks
        .into_iter()
        .map(|(mf, cached, need_entries)| {
            let store = &store;
            let start_snapshot_ids = &start_snapshot_ids;
            let args = &args;
            let staging_dir = &staging_dir;
            let rewritten_delete_file_sizes = &rewritten_delete_file_sizes;
            let read_budget = &read_budget;
            async move {
                let mut ignored_copy_plan = BTreeSet::new();
                let (rewritten_len, entries) = rewrite_manifest_file(
                    ctx,
                    store,
                    table_url,
                    mf,
                    cached,
                    need_entries,
                    start_sequence_number,
                    start_snapshot_ids,
                    &args.source_prefix,
                    &args.target_prefix,
                    staging_dir,
                    rewritten_delete_file_sizes,
                    false,
                    read_budget,
                    &mut ignored_copy_plan,
                )
                .await?;
                Ok::<_, DataFusionError>((
                    mf.manifest_path.clone(),
                    rewritten_len,
                    need_entries,
                    entries,
                ))
            }
        })
        .collect();
    let mut reused_results =
        futures::stream::iter(reused_futures).buffered(DEFAULT_MANIFEST_FETCH_CONCURRENCY);
    while let Some((path, rewritten_len, need_entries, entries)) = reused_results.try_next().await?
    {
        if need_entries {
            manifest_entries_for_counts.insert(path.clone(), entries);
        }
        manifest_lengths.insert(path, rewritten_len);
    }

    let rewritten_manifest_file_paths_count = i32::try_from(manifests_to_rewrite.len())
        .map_err(|_| DataFusionError::Execution("Rewritten manifest file count overflow".into()))?;
    let rewritten_manifest_paths: HashSet<&str> =
        manifests_to_rewrite.keys().map(String::as_str).collect();

    // 5. Rebuild manifest-list files to staging concurrently.
    let mut manifest_list_tasks = Vec::new();
    for snapshot in &valid_snapshots {
        if snapshot.manifest_list.is_empty() {
            if let Some(paths) = &snapshot.manifests {
                for path in paths {
                    if !path.starts_with(&args.source_prefix) {
                        return plan_err!(
                            "Encountered manifest file {path} not under the source prefix {}",
                            args.source_prefix
                        );
                    }
                    if rewritten_manifest_paths.contains(path.as_str()) {
                        copy_plan.insert((
                            copy_plan_path(path, &args.source_prefix, &staging_dir)?,
                            copy_plan_path(path, &args.source_prefix, &args.target_prefix)?,
                        ));
                    }
                }
            }
            continue;
        }
        if let Some(entries) = snapshot_manifests.get(&snapshot.snapshot_id) {
            manifest_list_tasks.push((*snapshot, entries));
        }
    }
    let manifest_list_futures: Vec<_> = manifest_list_tasks
        .into_iter()
        .map(|(snapshot, entries)| {
            let store = &store;
            let end_metadata = &end_metadata;
            let manifest_lengths = &manifest_lengths;
            let rewritten_manifest_paths = &rewritten_manifest_paths;
            let manifest_entries_for_counts = &manifest_entries_for_counts;
            let args = &args;
            let staging_dir = &staging_dir;
            async move {
                let mut local_copy_plan = BTreeSet::new();
                rewrite_manifest_list_file(
                    ctx,
                    store,
                    table_url,
                    snapshot,
                    end_metadata,
                    entries,
                    manifest_lengths,
                    rewritten_manifest_paths,
                    manifest_entries_for_counts,
                    &args.source_prefix,
                    &args.target_prefix,
                    staging_dir,
                    &mut local_copy_plan,
                )
                .await?;
                Ok::<_, DataFusionError>(local_copy_plan)
            }
        })
        .collect();
    let mut manifest_list_copy_plans =
        futures::stream::iter(manifest_list_futures).buffered(DEFAULT_MANIFEST_FETCH_CONCURRENCY);
    while let Some(local_copy_plan) = manifest_list_copy_plans.try_next().await? {
        copy_plan.extend(local_copy_plan);
    }

    // 6. Add statistics files copy plan for every rewritten version (excluding those in start version).
    add_statistics_copy_plan(
        start_metadata.as_ref(),
        &rewritten_statistics_paths,
        &args.source_prefix,
        &args.target_prefix,
        &mut copy_plan,
    )?;

    // 7. Write file-list CSV if requested.
    let file_list_location = if args.create_file_list {
        let file_list_path = format!("{staging_dir}{RESULT_LOCATION}");
        let mut csv = String::new();
        for (source, target) in &copy_plan {
            csv.push_str(&format_csv_field(source));
            csv.push(',');
            csv.push_str(&format_csv_field(target));
            csv.push('\n');
        }
        write_staging_relative_bytes(
            ctx,
            &store,
            table_url,
            &staging_dir,
            RESULT_LOCATION,
            csv.into_bytes(),
        )
        .await?;
        file_list_path
    } else {
        NOT_APPLICABLE.to_string()
    };

    let latest_version = file_name(&end_version_path).to_string();
    RecordBatch::try_new(
        invocation.procedure.schema(),
        vec![
            Arc::new(StringArray::from(vec![Some(latest_version)])),
            Arc::new(StringArray::from(vec![Some(file_list_location)])),
            Arc::new(Int32Array::from(vec![Some(
                rewritten_manifest_file_paths_count,
            )])),
            Arc::new(Int32Array::from(vec![Some(
                rewritten_delete_file_paths_count,
            )])),
        ],
    )
    .map_err(DataFusionError::from)
}

async fn load_current_metadata_with_location(
    ctx: &TaskContext,
    store: StoreContext,
    table_url: &Url,
    table: &ProcedureTable,
) -> Result<(String, TableMetadata, Url, StoreContext)> {
    let catalog_table = table
        .lakehouse_table()
        .map(|context| context.catalog_table());
    let catalog_info = match catalog_table {
        Some(catalog_table) => {
            IcebergCatalogCommitCoordinator::load_table_info(ctx, catalog_table).await?
        }
        None => CatalogTableInfo::default(),
    };
    let recorded_metadata_location = catalog_info
        .metadata_location
        .or_else(|| metadata_location_from_properties(&table.table_properties));
    let metadata_location = resolve_iceberg_metadata_location(
        table.lakehouse_table(),
        recorded_metadata_location,
        catalog_info.is_catalog_managed_iceberg_table
            || catalog_managed_iceberg_from_properties(&table.table_properties),
    )?;
    let full_location = match metadata_location {
        Some(location) => table_metadata_location(table_url, &location)?,
        None => {
            let latest = crate::table::find_latest_metadata_file(&store.base, table_url).await?;
            table_metadata_location(table_url, &latest)?
        }
    };
    let metadata = read_table_metadata(ctx, &store, &full_location).await?;
    let (resolved_url, resolved_store) =
        resolve_loaded_table_root(ctx, table.lakehouse_table(), table_url, store, &metadata)?;
    Ok((full_location, metadata, resolved_url, resolved_store))
}

fn resolve_loaded_table_root(
    ctx: &TaskContext,
    lakehouse_table: Option<&LakehouseExecutionContext>,
    table_url: &Url,
    store: StoreContext,
    metadata: &TableMetadata,
) -> Result<(Url, StoreContext)> {
    crate::operations::metadata_commit::validate_rest_table_uuid(lakehouse_table, metadata)?;
    if let Some(root) =
        crate::table::metadata_root_on_other_authority(table_url, &metadata.location)
    {
        let rebind_store = ctx
            .runtime_env()
            .object_store_registry
            .get_store(&root)
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let rebind_ctx = StoreContext::new(rebind_store, &root)?
            .with_registry(Arc::clone(&ctx.runtime_env().object_store_registry))
            .with_runtime(ctx.try_runtime_handle());
        return Ok((root, rebind_ctx));
    }
    Ok((table_url.clone(), store))
}

async fn resolve_io(
    ctx: &TaskContext,
    table_store: &StoreContext,
    location: &str,
) -> Result<(Arc<dyn ObjectStore>, ObjectPath)> {
    if let Some(url) = crate::utils::parse_absolute_url(location) {
        let store = ctx
            .runtime_env()
            .object_store_registry
            .get_store(&url)
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let path = table_store.resolve_to_absolute_path(location)?;
        Ok((store, path))
    } else {
        let (store, path) = table_store.resolve(location)?;
        Ok((store.clone(), path))
    }
}

fn resolve_staging_root(
    ctx: &TaskContext,
    table_store: &StoreContext,
    table_url: &Url,
    staging_dir: &str,
) -> Result<(Arc<dyn ObjectStore>, ObjectPath, Option<std::path::PathBuf>)> {
    if let Some(url) = crate::utils::parse_absolute_url(staging_dir) {
        let store = ctx
            .runtime_env()
            .object_store_registry
            .get_store(&url)
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        if url.scheme() == "file" {
            let root_fs = url
                .to_file_path()
                .map_err(|()| DataFusionError::Plan(format!("Invalid staging file URI {url}")))?;
            let base_path = ObjectPath::from_absolute_path(&root_fs)?;
            Ok((store, base_path, Some(root_fs)))
        } else {
            let base_path = table_store.resolve_to_absolute_path(staging_dir)?;
            Ok((store, base_path, None))
        }
    } else {
        let base_path = table_store.resolve_to_absolute_path(staging_dir)?;
        let local_root = (table_url.scheme() == "file")
            .then(|| std::path::PathBuf::from(FILE_SEPARATOR).join(base_path.as_ref()));
        Ok((table_store.base.clone(), base_path, local_root))
    }
}

fn append_literal_object_relative(base: &ObjectPath, relative: &str) -> Result<ObjectPath> {
    let relative = relative.trim_matches('/');
    if relative.is_empty() {
        return Ok(base.clone());
    }
    let joined = if base.as_ref().is_empty() {
        relative.to_string()
    } else {
        format!("{}/{relative}", base.as_ref())
    };
    ObjectPath::parse(joined).map_err(|error| DataFusionError::External(Box::new(error)))
}

fn append_literal_fs_relative(base: &std::path::Path, relative: &str) -> std::path::PathBuf {
    let mut full = base.to_path_buf();
    for segment in relative.split(FILE_SEPARATOR).filter(|s| !s.is_empty()) {
        full.push(segment);
    }
    full
}

fn canonicalize_existing_prefix(path: &std::path::Path) -> std::io::Result<std::path::PathBuf> {
    let mut current = path;
    let mut missing = Vec::new();
    while !current.exists() {
        let Some(name) = current.file_name() else {
            break;
        };
        missing.push(name.to_os_string());
        let Some(parent) = current.parent() else {
            break;
        };
        current = parent;
    }
    let mut canonical = if current.exists() {
        std::fs::canonicalize(current)?
    } else {
        current.to_path_buf()
    };
    for component in missing.into_iter().rev() {
        canonical.push(component);
    }
    Ok(canonical)
}

async fn same_staging_and_source(
    ctx: &TaskContext,
    table_store: &StoreContext,
    table_url: &Url,
    staging_dir: &str,
    relative: &str,
    source_location: &str,
) -> Result<bool> {
    let Ok((stg_store, stg_base, stg_local)) =
        resolve_staging_root(ctx, table_store, table_url, staging_dir)
    else {
        return Ok(false);
    };
    let stg_path = append_literal_object_relative(&stg_base, relative)?;
    let Ok((src_store, src_path)) = resolve_io(ctx, table_store, source_location).await else {
        return Ok(false);
    };
    if !Arc::ptr_eq(&stg_store, &src_store) {
        return Ok(false);
    }
    if stg_path == src_path {
        return Ok(true);
    }
    if let Some(stg_root_fs) = stg_local {
        let stg_fs = append_literal_fs_relative(&stg_root_fs, relative);
        let src_fs = std::path::PathBuf::from(FILE_SEPARATOR).join(src_path.as_ref());
        if let (Ok(stg_canon), Ok(src_canon)) = (
            canonicalize_existing_prefix(&stg_fs),
            canonicalize_existing_prefix(&src_fs),
        ) && stg_canon == src_canon
        {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn object_exists(
    ctx: &TaskContext,
    table_store: &StoreContext,
    location: &str,
) -> Result<bool> {
    if location.trim().is_empty() {
        return Ok(false);
    }
    let (store, path) = resolve_io(ctx, table_store, location).await?;
    match store.head(&path).await {
        Ok(_) => Ok(true),
        Err(object_store::Error::NotFound { .. }) => Ok(false),
        Err(error) => Err(DataFusionError::External(Box::new(error))),
    }
}

async fn read_object_bytes(
    ctx: &TaskContext,
    table_store: &StoreContext,
    location: &str,
) -> Result<Bytes> {
    let (store, path) = resolve_io(ctx, table_store, location).await?;
    store
        .get(&path)
        .await
        .map_err(|error| DataFusionError::External(Box::new(error)))?
        .bytes()
        .await
        .map_err(|error| DataFusionError::External(Box::new(error)))
}

async fn read_object_bytes_bounded(
    ctx: &TaskContext,
    table_store: &StoreContext,
    location: &str,
    budget: &PayloadBudget,
) -> Result<Bytes> {
    let (store, path) = resolve_io(ctx, table_store, location).await?;
    let result = store
        .get(&path)
        .await
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    budget.consume_input(result.meta.size)?;
    result
        .bytes()
        .await
        .map_err(|error| DataFusionError::External(Box::new(error)))
}

async fn write_staging_relative_bytes(
    ctx: &TaskContext,
    table_store: &StoreContext,
    table_url: &Url,
    staging_dir: &str,
    relative: &str,
    bytes: Vec<u8>,
) -> Result<()> {
    let (store, base_path, _) = resolve_staging_root(ctx, table_store, table_url, staging_dir)?;
    let path = append_literal_object_relative(&base_path, relative)?;
    store
        .put(&path, PutPayload::from(Bytes::from(bytes)))
        .await
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    Ok(())
}

async fn write_staged_object_bytes(
    ctx: &TaskContext,
    table_store: &StoreContext,
    table_url: &Url,
    source_location: &str,
    source_prefix: &str,
    staging_dir: &str,
    bytes: Vec<u8>,
) -> Result<()> {
    let relative = relativize(source_location, source_prefix)?;
    if same_staging_and_source(
        ctx,
        table_store,
        table_url,
        staging_dir,
        &relative,
        source_location,
    )
    .await?
    {
        return plan_err!("Staging location cannot overwrite source file {source_location}");
    }
    write_staging_relative_bytes(ctx, table_store, table_url, staging_dir, &relative, bytes).await
}

async fn read_table_metadata(
    ctx: &TaskContext,
    table_store: &StoreContext,
    location: &str,
) -> Result<TableMetadata> {
    let raw = read_object_bytes(ctx, table_store, location).await?;
    let decoded = decode_metadata_file(location, &raw)
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    TableMetadata::from_json(&decoded).map_err(|error| DataFusionError::External(Box::new(error)))
}

async fn validate_version(
    ctx: &TaskContext,
    table_store: &StoreContext,
    current_metadata_location: &str,
    current_metadata: &TableMetadata,
    version_file_name: &str,
) -> Result<String> {
    let mut version_file = None;
    if file_name(current_metadata_location) == version_file_name {
        version_file = Some(current_metadata_location.to_string());
    }
    for entry in &current_metadata.metadata_log {
        if file_name(&entry.metadata_file) == version_file_name {
            version_file = Some(entry.metadata_file.clone());
        }
    }
    let Some(version_file) = version_file else {
        return plan_err!("Cannot find provided version file {version_file_name} in metadata log.");
    };
    if !object_exists(ctx, table_store, &version_file).await? {
        return plan_err!("Version file {version_file} does not exist.");
    }
    Ok(version_file)
}

fn metadata_directory(current_metadata_location: &str) -> Result<String> {
    let Some(last_index) = current_metadata_location.rfind(FILE_SEPARATOR) else {
        return plan_err!("Failed to get the metadata file root directory");
    };
    let dir = &current_metadata_location[..=last_index];
    if dir.is_empty() {
        return plan_err!("Failed to get the metadata file root directory");
    }
    // Default staging is a URI derived from a literal Iceberg metadata pointer.
    if crate::utils::parse_absolute_url(dir).is_some_and(|url| url.scheme() == "file") {
        return Ok(crate::io::literal_file_url(dir)?.to_string());
    }
    Ok(dir.to_string())
}

fn collect_metadata_statistics_paths(metadata: &TableMetadata, out: &mut BTreeSet<String>) {
    for stat in &metadata.statistics {
        out.insert(stat.statistics_path.clone());
    }
    for stat in &metadata.partition_statistics {
        out.insert(stat.statistics_path.clone());
    }
}

#[expect(clippy::too_many_arguments)]
async fn rewrite_version_files(
    ctx: &TaskContext,
    store: &StoreContext,
    table_url: &Url,
    end_metadata: &TableMetadata,
    end_version_path: &str,
    start_version_path: Option<&str>,
    source_prefix: &str,
    target_prefix: &str,
    staging_dir: &str,
    copy_plan: &mut BTreeSet<(String, String)>,
    statistics_paths: &mut BTreeSet<String>,
) -> Result<()> {
    collect_metadata_statistics_paths(end_metadata, statistics_paths);
    rewrite_version_file(
        ctx,
        store,
        table_url,
        end_metadata,
        end_version_path,
        source_prefix,
        target_prefix,
        staging_dir,
        copy_plan,
    )
    .await?;

    let previous_paths: Vec<String> = end_metadata
        .metadata_log
        .iter()
        .rev()
        .take_while(|entry| start_version_path != Some(entry.metadata_file.as_str()))
        .map(|entry| entry.metadata_file.clone())
        .collect();

    // Check that the full history exists before staging any previous version. The
    // first batch's GETs already check existence, so only probe later batches.
    let checks: Vec<_> = previous_paths
        .iter()
        .skip(DEFAULT_MANIFEST_FETCH_CONCURRENCY)
        .map(|path| async move {
            if !object_exists(ctx, store, path).await? {
                return plan_err!("Version file {path} doesn't exist");
            }
            Ok::<_, DataFusionError>(())
        })
        .collect();
    futures::stream::iter(checks)
        .buffered(DEFAULT_MANIFEST_FETCH_CONCURRENCY)
        .try_collect::<()>()
        .await?;

    // Each version may repeat the entire snapshot history. Retain only one
    // batch of decoded tables, even when the metadata log is very long.
    for batch in previous_paths.chunks(DEFAULT_MANIFEST_FETCH_CONCURRENCY) {
        let reads = batch.iter().map(|version_path| async move {
            if version_path.trim().is_empty() {
                return plan_err!("Version file {version_path} doesn't exist");
            }
            let (obj_store, path) = resolve_io(ctx, store, version_path).await?;
            let raw = match obj_store.get(&path).await {
                Ok(result) => result
                    .bytes()
                    .await
                    .map_err(|error| DataFusionError::External(Box::new(error)))?,
                Err(object_store::Error::NotFound { .. }) => {
                    return plan_err!("Version file {version_path} doesn't exist");
                }
                Err(error) => return Err(DataFusionError::External(Box::new(error))),
            };
            let decoded = decode_metadata_file(version_path, &raw)
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            let metadata = TableMetadata::from_json(&decoded)
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            Ok::<_, DataFusionError>((version_path, metadata))
        });
        let versions = futures::future::try_join_all(reads).await?;
        for (_, metadata) in &versions {
            collect_metadata_statistics_paths(metadata, statistics_paths);
        }

        let writes = versions
            .into_iter()
            .map(|(version_path, metadata)| async move {
                let mut local_copy_plan = BTreeSet::new();
                rewrite_version_file(
                    ctx,
                    store,
                    table_url,
                    &metadata,
                    version_path,
                    source_prefix,
                    target_prefix,
                    staging_dir,
                    &mut local_copy_plan,
                )
                .await?;
                Ok::<_, DataFusionError>(local_copy_plan)
            });
        for local_copy_plan in futures::future::try_join_all(writes).await? {
            copy_plan.extend(local_copy_plan);
        }
    }

    Ok(())
}

#[expect(clippy::too_many_arguments)]
async fn rewrite_version_file(
    ctx: &TaskContext,
    store: &StoreContext,
    table_url: &Url,
    metadata: &TableMetadata,
    version_file_path: &str,
    source_prefix: &str,
    target_prefix: &str,
    staging_dir: &str,
    copy_plan: &mut BTreeSet<(String, String)>,
) -> Result<()> {
    let staged = copy_plan_path(version_file_path, source_prefix, staging_dir)?;
    let rewritten = replace_metadata_paths(metadata, source_prefix, target_prefix)?;
    let json = rewritten
        .to_json()
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let encoded = encode_metadata_file(&staged, &json)
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    write_staged_object_bytes(
        ctx,
        store,
        table_url,
        version_file_path,
        source_prefix,
        staging_dir,
        encoded,
    )
    .await?;
    copy_plan.insert((
        staged,
        copy_plan_path(version_file_path, source_prefix, target_prefix)?,
    ));
    Ok(())
}

fn replace_metadata_paths(
    metadata: &TableMetadata,
    source_prefix: &str,
    target_prefix: &str,
) -> Result<TableMetadata> {
    let mut updated = metadata.clone();
    updated.location = new_path(&metadata.location, source_prefix, target_prefix)?;

    for key in [
        OBJECT_STORE_PATH_PROPERTY,
        WRITE_FOLDER_STORAGE_LOCATION_PROPERTY,
        WRITE_DATA_LOCATION_PROPERTY,
        WRITE_METADATA_LOCATION_PROPERTY,
    ] {
        if let Some(value) = updated.properties.get(key).cloned() {
            if is_relative_table_location_property(key, &value) {
                validate_preserved_relative_property(
                    key,
                    &value,
                    &metadata.location,
                    &updated.location,
                    source_prefix,
                    target_prefix,
                )?;
                continue;
            }
            updated.properties.insert(
                key.to_string(),
                new_path(&value, source_prefix, target_prefix)?,
            );
        }
    }

    for snapshot in &mut updated.snapshots {
        if !snapshot.manifest_list.is_empty() {
            snapshot.manifest_list =
                new_path(&snapshot.manifest_list, source_prefix, target_prefix)?;
        }
        if let Some(manifests) = &mut snapshot.manifests {
            for manifest_path in manifests {
                *manifest_path = new_path(manifest_path, source_prefix, target_prefix)?;
            }
        }
    }

    for entry in &mut updated.metadata_log {
        entry.metadata_file = new_path(&entry.metadata_file, source_prefix, target_prefix)?;
    }

    for stat in &mut updated.statistics {
        stat.statistics_path = new_path(&stat.statistics_path, source_prefix, target_prefix)?;
    }

    for stat in &mut updated.partition_statistics {
        stat.statistics_path = new_path(&stat.statistics_path, source_prefix, target_prefix)?;
    }

    Ok(updated)
}

fn add_statistics_copy_plan(
    start_metadata: Option<&TableMetadata>,
    rewritten_statistics_paths: &BTreeSet<String>,
    source_prefix: &str,
    target_prefix: &str,
    copy_plan: &mut BTreeSet<(String, String)>,
) -> Result<()> {
    let start_stat_paths: HashSet<&str> = start_metadata
        .map(|metadata| {
            metadata
                .statistics
                .iter()
                .map(|stat| stat.statistics_path.as_str())
                .chain(
                    metadata
                        .partition_statistics
                        .iter()
                        .map(|stat| stat.statistics_path.as_str()),
                )
                .collect()
        })
        .unwrap_or_default();

    for stat_path in rewritten_statistics_paths {
        if !start_stat_paths.contains(stat_path.as_str()) {
            copy_plan.insert((
                stat_path.clone(),
                new_path(stat_path, source_prefix, target_prefix)?,
            ));
        }
    }
    Ok(())
}

fn manifest_committed_after(
    manifest: &ManifestFile,
    start_sequence_number: i64,
    start_snapshot_ids: &HashSet<i64>,
) -> bool {
    if start_sequence_number > 0 && manifest.sequence_number != start_sequence_number {
        return manifest.sequence_number > start_sequence_number;
    }
    !start_snapshot_ids.contains(&manifest.added_snapshot_id)
}

fn entry_committed_after(
    entry: &ManifestEntry,
    start_sequence_number: i64,
    start_snapshot_ids: &HashSet<i64>,
) -> bool {
    if start_sequence_number > 0
        && let Some(file_seq) = entry.file_sequence_number
        && file_seq != start_sequence_number
    {
        return file_seq > start_sequence_number;
    }
    entry
        .snapshot_id
        .is_none_or(|id| !start_snapshot_ids.contains(&id))
}

#[expect(clippy::too_many_arguments)]
async fn rewrite_manifest_file(
    ctx: &TaskContext,
    store: &StoreContext,
    table_url: &Url,
    descriptor: &ManifestFile,
    cached_manifest: Option<CachedDeleteManifest>,
    need_entries: bool,
    start_sequence_number: i64,
    start_snapshot_ids: &HashSet<i64>,
    source_prefix: &str,
    target_prefix: &str,
    staging_dir: &str,
    rewritten_delete_file_sizes: &HashMap<String, u64>,
    stage_output: bool,
    read_budget: &ManifestReadBudget,
    copy_plan: &mut BTreeSet<(String, String)>,
) -> Result<(i64, Vec<ManifestEntry>)> {
    let (manifest_metadata, entries) = match cached_manifest {
        Some(CachedDeleteManifest::Decoded(metadata, entries)) => (metadata, entries),
        Some(CachedDeleteManifest::Encoded(bytes, count)) => {
            decode_all_entries(&bytes, descriptor, count)?
        }
        None => {
            let bytes = read_manifest_bytes(store, descriptor, read_budget).await?;
            let decoded = decode_all_entries(&bytes, descriptor, read_budget.remaining_entries()?)?;
            read_budget.consume_entries(decoded.1.len())?;
            decoded
        }
    };
    let mut writer = ManifestWriter::new(
        Some(descriptor.added_snapshot_id),
        descriptor.key_metadata.clone(),
        manifest_metadata,
    );
    let mut rewritten_entries = if need_entries {
        Vec::with_capacity(entries.len())
    } else {
        Vec::new()
    };

    for mut entry in entries {
        let source_file_path = entry.data_file.file_path.clone();
        if !source_file_path.starts_with(source_prefix) {
            return match entry.data_file.content {
                DataContentType::Data => plan_err!(
                    "Encountered data file {source_file_path} not under the source prefix {source_prefix}"
                ),
                DataContentType::PositionDeletes => plan_err!(
                    "Expected delete file {source_file_path} to start with prefix: {source_prefix}"
                ),
                DataContentType::EqualityDeletes => plan_err!(
                    "Expected delete file to be under the source prefix: {source_prefix} but was {source_file_path}"
                ),
            };
        }

        let target_file_path = new_path(&source_file_path, source_prefix, target_prefix)?;
        entry.data_file.file_path = target_file_path;

        let is_live = matches!(
            entry.status,
            ManifestStatus::Added | ManifestStatus::Existing
        );
        let in_copy_plan = stage_output
            && is_live
            && entry_committed_after(&entry, start_sequence_number, start_snapshot_ids);

        match entry.data_file.content {
            DataContentType::Data => {
                if in_copy_plan {
                    copy_plan.insert((
                        copy_plan_path(&source_file_path, source_prefix, source_prefix)?,
                        copy_plan_path(&source_file_path, source_prefix, target_prefix)?,
                    ));
                }
            }
            DataContentType::PositionDeletes => {
                if let Some(&new_size) = rewritten_delete_file_sizes.get(&source_file_path) {
                    entry.data_file.file_size_in_bytes = new_size;
                    if entry.data_file.file_format == DataFileFormat::Parquet {
                        entry.data_file.column_sizes.clear();
                        entry.data_file.split_offsets.clear();
                    }
                }
                rewrite_path_bounds(&mut entry.data_file, source_prefix, target_prefix);
                if let Some(referenced) = entry.data_file.referenced_data_file.as_mut() {
                    *referenced = new_path(referenced, source_prefix, target_prefix)?;
                }
                if in_copy_plan {
                    copy_plan.insert((
                        copy_plan_path(&source_file_path, source_prefix, staging_dir)?,
                        copy_plan_path(&source_file_path, source_prefix, target_prefix)?,
                    ));
                }
            }
            DataContentType::EqualityDeletes => {
                if in_copy_plan {
                    copy_plan.insert((
                        copy_plan_path(&source_file_path, source_prefix, source_prefix)?,
                        copy_plan_path(&source_file_path, source_prefix, target_prefix)?,
                    ));
                }
            }
        }

        if need_entries {
            rewritten_entries.push(entry.clone());
        }
        writer.add_entry(entry);
    }

    let bytes = writer
        .to_avro_bytes_with_limit(MAX_OUTPUT_BYTES)
        .map_err(DataFusionError::Execution)?;
    let rewritten_len = i64::try_from(bytes.len())
        .map_err(|_| DataFusionError::Execution("Rewritten manifest size overflow".into()))?;
    if stage_output {
        write_staged_object_bytes(
            ctx,
            store,
            table_url,
            &descriptor.manifest_path,
            source_prefix,
            staging_dir,
            bytes,
        )
        .await?;
    }
    Ok((rewritten_len, rewritten_entries))
}

fn rewrite_path_bounds(data_file: &mut DataFile, source_prefix: &str, target_prefix: &str) {
    for bounds in [&mut data_file.lower_bounds, &mut data_file.upper_bounds] {
        let Some(datum) = bounds.get(&POS_DELETE_FILE_PATH_FIELD_ID) else {
            continue;
        };
        let bound_str = match &datum.literal {
            PrimitiveLiteral::String(value) => Some(value.as_str()),
            PrimitiveLiteral::Binary(bytes) => std::str::from_utf8(bytes).ok(),
            _ => None,
        };
        match bound_str.map(|old_path| relativize(old_path, source_prefix)) {
            Some(Ok(rel)) => {
                let rewritten = combine_paths(target_prefix, &rel);
                bounds.insert(
                    POS_DELETE_FILE_PATH_FIELD_ID,
                    Datum::new(PrimitiveType::String, PrimitiveLiteral::String(rewritten)),
                );
            }
            _ => {
                bounds.remove(&POS_DELETE_FILE_PATH_FIELD_ID);
            }
        }
    }
}

#[expect(clippy::too_many_arguments)]
async fn rewrite_manifest_list_file(
    ctx: &TaskContext,
    store: &StoreContext,
    table_url: &Url,
    snapshot: &Snapshot,
    end_metadata: &TableMetadata,
    manifests: &[ManifestFile],
    manifest_lengths: &HashMap<String, i64>,
    rewritten_manifest_paths: &HashSet<&str>,
    manifest_entries_for_counts: &HashMap<String, Vec<ManifestEntry>>,
    source_prefix: &str,
    target_prefix: &str,
    staging_dir: &str,
    copy_plan: &mut BTreeSet<(String, String)>,
) -> Result<()> {
    let mut writer = ManifestListWriter::new();
    for mf in manifests {
        if !mf.manifest_path.starts_with(source_prefix) {
            return plan_err!(
                "Encountered manifest file {} not under the source prefix {source_prefix}",
                mf.manifest_path
            );
        }
        let mut new_mf = mf.clone();
        new_mf.manifest_path = new_path(&mf.manifest_path, source_prefix, target_prefix)?;
        if let Some(&new_length) = manifest_lengths.get(&mf.manifest_path) {
            new_mf.manifest_length = new_length;
        }
        if end_metadata.format_version >= FormatVersion::V2
            && missing_counts(&new_mf)
            && let Some(entries) = manifest_entries_for_counts.get(&mf.manifest_path)
        {
            populate_counts(&mut new_mf, entries)?;
        }
        if rewritten_manifest_paths.contains(mf.manifest_path.as_str()) {
            copy_plan.insert((
                copy_plan_path(&mf.manifest_path, source_prefix, staging_dir)?,
                copy_plan_path(&mf.manifest_path, source_prefix, target_prefix)?,
            ));
        }
        writer.append(new_mf);
    }

    let bytes = writer
        .to_bytes_with_context_and_limit(
            ManifestListWriteContext {
                version: end_metadata.format_version,
                snapshot_id: snapshot.snapshot_id,
                parent_snapshot_id: snapshot.parent_snapshot_id,
                sequence_number: snapshot.sequence_number,
                first_row_id: snapshot.first_row_id,
            },
            MAX_OUTPUT_BYTES,
        )
        .map_err(DataFusionError::Execution)?;

    let staged_ml_path = copy_plan_path(&snapshot.manifest_list, source_prefix, staging_dir)?;
    write_staged_object_bytes(
        ctx,
        store,
        table_url,
        &snapshot.manifest_list,
        source_prefix,
        staging_dir,
        bytes,
    )
    .await?;
    copy_plan.insert((
        staged_ml_path,
        copy_plan_path(&snapshot.manifest_list, source_prefix, target_prefix)?,
    ));
    Ok(())
}

#[expect(clippy::too_many_arguments)]
async fn rewrite_position_delete_file(
    ctx: &TaskContext,
    store: &StoreContext,
    table_url: &Url,
    path: &str,
    format: DataFileFormat,
    source_prefix: &str,
    target_prefix: &str,
    staging_dir: &str,
    stage_output: bool,
    payload_budget: &PayloadBudget,
) -> Result<u64> {
    if !path.starts_with(source_prefix) {
        return plan_err!("Expected delete file {path} to start with prefix: {source_prefix}");
    }
    let raw_bytes = read_object_bytes_bounded(ctx, store, path, payload_budget).await?;

    let rewritten_bytes = match format {
        DataFileFormat::Puffin => rewrite_puffin_dv_bytes(
            &raw_bytes,
            source_prefix,
            target_prefix,
            payload_budget.max_output_bytes,
        )?,
        DataFileFormat::Parquet => rewrite_parquet_position_delete_bytes(
            &raw_bytes,
            path,
            source_prefix,
            target_prefix,
            payload_budget.max_output_bytes,
        )?,
        other => {
            return not_impl_err!(
                "rewrite_table_path does not support {other:?} position delete files"
            );
        }
    };

    payload_budget.check_output(rewritten_bytes.len())?;
    let rewritten_len = rewritten_bytes.len() as u64;
    if stage_output {
        write_staged_object_bytes(
            ctx,
            store,
            table_url,
            path,
            source_prefix,
            staging_dir,
            rewritten_bytes,
        )
        .await?;
    }
    Ok(rewritten_len)
}

fn rewrite_puffin_dv_bytes(
    bytes: &[u8],
    source_prefix: &str,
    target_prefix: &str,
    max_output_bytes: usize,
) -> Result<Vec<u8>> {
    if bytes.len() < 20 || &bytes[..4] != PUFFIN_MAGIC || &bytes[bytes.len() - 4..] != PUFFIN_MAGIC
    {
        return exec_err!("Invalid Iceberg Puffin deletion vector file");
    }
    let flags_start = bytes.len() - 8;
    let footer_size_start = bytes.len() - 12;
    let flags = u32::from_le_bytes(
        bytes[flags_start..flags_start + 4]
            .try_into()
            .map_err(|_| DataFusionError::Execution("Invalid Puffin flags".into()))?,
    );
    if flags & PUFFIN_FLAG_FOOTER_COMPRESSED != 0 {
        return not_impl_err!(
            "rewrite_table_path does not support compressed Puffin deletion vector footers"
        );
    }
    let footer_size = i32::from_le_bytes(
        bytes[footer_size_start..footer_size_start + 4]
            .try_into()
            .map_err(|_| DataFusionError::Execution("Invalid Puffin footer size".into()))?,
    );
    let footer_size = usize::try_from(footer_size)
        .map_err(|_| DataFusionError::Execution("Negative Puffin footer size".into()))?;
    let footer_payload_start = footer_size_start
        .checked_sub(footer_size)
        .ok_or_else(|| DataFusionError::Execution("Truncated Puffin footer".into()))?;
    let footer_magic_start = footer_payload_start
        .checked_sub(4)
        .ok_or_else(|| DataFusionError::Execution("Truncated Puffin footer magic".into()))?;
    if &bytes[footer_magic_start..footer_payload_start] != PUFFIN_MAGIC {
        return exec_err!("Missing Puffin footer magic");
    }

    let mut footer: serde_json::Value =
        serde_json::from_slice(&bytes[footer_payload_start..footer_size_start])
            .map_err(|error| DataFusionError::External(Box::new(error)))?;

    let blobs = footer
        .get_mut("blobs")
        .and_then(serde_json::Value::as_array_mut)
        .ok_or_else(|| DataFusionError::Execution("Puffin footer is missing blobs array".into()))?;

    for blob in blobs.iter_mut() {
        if let Some(properties) = blob
            .get_mut("properties")
            .and_then(serde_json::Value::as_object_mut)
            && let Some(referenced) = properties
                .get("referenced-data-file")
                .and_then(serde_json::Value::as_str)
        {
            let rewritten = new_path(referenced, source_prefix, target_prefix)?;
            properties.insert(
                "referenced-data-file".to_string(),
                serde_json::Value::String(rewritten),
            );
        }
    }

    if footer_magic_start > max_output_bytes {
        return exec_err!("Delete file output byte limit exceeded");
    }
    let mut out = Vec::with_capacity(
        footer_magic_start
            .saturating_add(footer_size)
            .saturating_add(64),
    );
    out.extend_from_slice(&bytes[..footer_magic_start]);
    if let Some(object) = footer.as_object()
        && object.len() == 1
        && let Some(blobs) = object.get("blobs").and_then(serde_json::Value::as_array)
    {
        append_puffin_footer(&mut out, blobs.clone())?;
    } else {
        let footer_json = serde_json::to_vec(&footer)
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let new_footer_size = i32::try_from(footer_json.len())
            .map_err(|_| DataFusionError::Execution("Iceberg Puffin footer is too large".into()))?;
        out.extend_from_slice(PUFFIN_MAGIC);
        out.extend_from_slice(&footer_json);
        out.extend_from_slice(&new_footer_size.to_le_bytes());
        out.extend_from_slice(&[0; 4]);
        out.extend_from_slice(PUFFIN_MAGIC);
    }
    if out.len() > max_output_bytes {
        return exec_err!("Delete file output byte limit exceeded");
    }
    Ok(out)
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
        .or_else(|| schema.index_of(name).ok())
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

fn rewrite_parquet_position_delete_bytes(
    raw_bytes: &Bytes,
    delete_file_path: &str,
    source_prefix: &str,
    target_prefix: &str,
    max_output_bytes: usize,
) -> Result<Vec<u8>> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(raw_bytes.clone())
        .map_err(|error| DataFusionError::External(Box::new(error)))?
        .build()
        .map_err(|error| DataFusionError::External(Box::new(error)))?;

    let output_schema = Arc::new(position_delete_arrow_schema());
    let mut arrow_writer = ArrowWriter::try_new(
        Vec::new(),
        Arc::clone(&output_schema),
        Some(WriterProperties::builder().build()),
    )
    .map_err(|error| DataFusionError::External(Box::new(error)))?;

    for batch in reader {
        let batch = batch.map_err(|error| DataFusionError::External(Box::new(error)))?;
        if batch.num_rows() == 0 {
            continue;
        }
        let schema = batch.schema();
        let file_idx = find_pos_delete_column(
            &schema,
            POS_DELETE_FILE_PATH_COL,
            POS_DELETE_FILE_PATH_FIELD_ID_STR,
        )
        .ok_or_else(|| {
            DataFusionError::Execution(format!(
                "Position-delete file {delete_file_path} is missing '{POS_DELETE_FILE_PATH_COL}' column"
            ))
        })?;
        let pos_idx = find_pos_delete_column(
            &schema,
            POS_DELETE_POS_COL,
            POS_DELETE_POS_FIELD_ID_STR,
        )
        .ok_or_else(|| {
            DataFusionError::Execution(format!(
                "Position-delete file {delete_file_path} is missing '{POS_DELETE_POS_COL}' column"
            ))
        })?;
        if let Some(row_idx) =
            find_pos_delete_column(&schema, POS_DELETE_ROW_COL, POS_DELETE_ROW_FIELD_ID_STR)
        {
            let row_col = batch.column(row_idx);
            if row_col.null_count() < row_col.len() {
                return plan_err!(
                    "Cannot rewrite position delete file with row data for {delete_file_path}"
                );
            }
        }

        let file_col =
            StringColumnRef::try_from_array(batch.column(file_idx).as_ref(), delete_file_path)?;
        let pos_col = batch
            .column(pos_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "Position-delete file {delete_file_path} '{POS_DELETE_POS_COL}' column must be Int64"
                ))
            })?;

        let num_rows = batch.num_rows();
        let has_null_pos = pos_col.null_count() > 0;
        let mut rewritten_paths =
            StringBuilder::with_capacity(num_rows, num_rows.saturating_mul(64));
        let mut last_old_path: Option<&str> = None;
        let mut last_new_path = String::new();
        for row in 0..num_rows {
            if file_col.is_null(row) {
                return exec_err!(
                    "Position-delete file {delete_file_path} contains null file_path"
                );
            }
            let old_path = file_col.value(row);
            if last_old_path != Some(old_path) {
                if !old_path.starts_with(source_prefix) {
                    return plan_err!(
                        "Expected delete file to be under the source prefix: {source_prefix} but was {old_path}"
                    );
                }
                last_new_path = new_path(old_path, source_prefix, target_prefix)?;
                last_old_path = Some(old_path);
            }
            rewritten_paths.append_value(&last_new_path);
            if has_null_pos && pos_col.is_null(row) {
                return exec_err!("Position-delete file {delete_file_path} contains null position");
            }
        }

        let out_batch = RecordBatch::try_new(
            Arc::clone(&output_schema),
            vec![
                Arc::new(rewritten_paths.finish()),
                Arc::clone(batch.column(pos_idx)),
            ],
        )?;
        arrow_writer
            .write(&out_batch)
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        if arrow_writer
            .bytes_written()
            .saturating_add(arrow_writer.in_progress_size())
            > max_output_bytes
        {
            return exec_err!("Delete file output byte limit exceeded");
        }
    }

    let out = arrow_writer
        .into_inner()
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    if out.len() > max_output_bytes {
        return exec_err!("Delete file output byte limit exceeded");
    }
    Ok(out)
}

enum StringColumnRef<'a> {
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
}

impl<'a> StringColumnRef<'a> {
    fn try_from_array(array: &'a dyn Array, delete_file_path: &str) -> Result<Self> {
        if let Some(arr) = array.as_any().downcast_ref::<StringArray>() {
            return Ok(Self::Utf8(arr));
        }
        if let Some(arr) = array.as_any().downcast_ref::<LargeStringArray>() {
            return Ok(Self::LargeUtf8(arr));
        }
        if let Some(arr) = array.as_any().downcast_ref::<StringViewArray>() {
            return Ok(Self::Utf8View(arr));
        }
        exec_err!(
            "Position-delete file {delete_file_path} '{POS_DELETE_FILE_PATH_COL}' column must be string"
        )
    }

    #[inline]
    fn is_null(&self, row: usize) -> bool {
        match self {
            Self::Utf8(arr) => arr.is_null(row),
            Self::LargeUtf8(arr) => arr.is_null(row),
            Self::Utf8View(arr) => arr.is_null(row),
        }
    }

    #[inline]
    fn value(&self, row: usize) -> &'a str {
        match self {
            Self::Utf8(arr) => arr.value(row),
            Self::LargeUtf8(arr) => arr.value(row),
            Self::Utf8View(arr) => arr.value(row),
        }
    }
}

fn format_csv_field(field: &str) -> String {
    if field.contains([',', '"', '\n', '\r']) {
        let mut escaped = String::with_capacity(field.len() + 2);
        escaped.push('"');
        for ch in field.chars() {
            if ch == '"' {
                escaped.push('"');
            }
            escaped.push(ch);
        }
        escaped.push('"');
        escaped
    } else {
        field.to_string()
    }
}

pub(super) fn maybe_append_file_separator(path: &str) -> String {
    if path.ends_with(FILE_SEPARATOR) {
        path.to_string()
    } else {
        format!("{path}{FILE_SEPARATOR}")
    }
}

pub(super) fn file_name(path: &str) -> &str {
    match path.rfind(FILE_SEPARATOR) {
        Some(idx) => &path[idx + 1..],
        None => path,
    }
}

pub(super) fn relativize(path: &str, prefix: &str) -> Result<String> {
    let to_remove = maybe_append_file_separator(prefix);
    let normalized_path = maybe_append_file_separator(path);
    if !normalized_path.starts_with(&to_remove) {
        return plan_err!("Path {normalized_path} does not start with {to_remove}");
    }
    if normalized_path == to_remove {
        Ok(String::new())
    } else {
        Ok(path[to_remove.len()..].to_string())
    }
}

pub(super) fn combine_paths(absolute_path: &str, relative_path: &str) -> String {
    if relative_path.is_empty() {
        absolute_path.to_string()
    } else {
        format!(
            "{}{relative_path}",
            maybe_append_file_separator(absolute_path)
        )
    }
}

pub(super) fn new_path(path: &str, source_prefix: &str, target_prefix: &str) -> Result<String> {
    Ok(combine_paths(
        target_prefix,
        &relativize(path, source_prefix)?,
    ))
}

/// Relative `write.data.path` and `write.metadata.path` values stay relative to
/// `metadata.location` and move with the table without prefix rewriting.
fn is_relative_table_location_property(key: &str, value: &str) -> bool {
    if key != WRITE_DATA_LOCATION_PROPERTY && key != WRITE_METADATA_LOCATION_PROPERTY {
        return false;
    }
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return true;
    }
    let normalized = if key == WRITE_METADATA_LOCATION_PROPERTY && cfg!(unix) {
        trimmed.to_owned()
    } else {
        trimmed.replace('\\', "/")
    };
    !normalized.starts_with('/')
        && crate::utils::parse_absolute_url(trimmed).is_none()
        && crate::utils::file_url_from_absolute_path(&normalized).is_none()
}

fn parse_directory_url(path: &str) -> Result<Url> {
    let mut url = sail_data_source::parse_absolute_directory_url(path).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "Iceberg table location must be an absolute path or URL: {path}"
        ))
    })?;
    if url.path().ends_with("//") {
        url.set_path(&format!("{}/", url.path().trim_end_matches('/')));
    }
    Ok(url)
}

fn validate_preserved_relative_property(
    key: &str,
    value: &str,
    source_location: &str,
    target_location: &str,
    source_prefix: &str,
    target_prefix: &str,
) -> Result<()> {
    if value.trim().is_empty() {
        return Ok(());
    }
    let source_table_url = parse_directory_url(source_location)?;
    let target_table_url = parse_directory_url(target_location)?;
    let source_prefix_url = parse_directory_url(source_prefix)?;
    let target_prefix_url = parse_directory_url(target_prefix)?;

    let resolve = |table_url: &Url| -> Result<Option<Url>> {
        if key == WRITE_METADATA_LOCATION_PROPERTY {
            let properties = HashMap::from([(key.to_string(), value.to_string())]);
            crate::physical_plan::write_location::resolve_metadata_directory(&properties, table_url)
        } else {
            crate::physical_plan::write_location::resolve_data_location_from_property_value(
                Some(value),
                table_url,
            )
        }
    };
    let Some(resolved_source) = resolve(&source_table_url)? else {
        return Ok(());
    };
    let Some(resolved_target) = resolve(&target_table_url)? else {
        return Ok(());
    };

    let format_prefix = |url: &Url| -> String {
        if key == WRITE_METADATA_LOCATION_PROPERTY && url.scheme() == "file" {
            format!("file://{}{}", url.authority(), url.path())
        } else {
            url.to_string()
        }
    };
    let format_resolved = |url: &Url| -> Result<String> {
        if key == WRITE_METADATA_LOCATION_PROPERTY && url.scheme() == "file" {
            crate::physical_plan::write_location::local_metadata_location(url)
        } else {
            Ok(url.to_string())
        }
    };

    let resolved_source = format_resolved(&resolved_source)?;
    let resolved_target = format_resolved(&resolved_target)?;
    let expected_target = new_path(
        &resolved_source,
        &format_prefix(&source_prefix_url),
        &format_prefix(&target_prefix_url),
    )?;
    if strip_trailing_slashes(&resolved_target) != strip_trailing_slashes(&expected_target) {
        return plan_err!(
            "Relative property '{key}' = '{value}' resolves to {resolved_target} after rewrite, expected {expected_target}"
        );
    }
    Ok(())
}

/// The file list uses URIs. Only the relative Iceberg object key is literal.
/// The caller already supplied an encoded staging, source, or target prefix.
fn copy_plan_path(original_path: &str, source_prefix: &str, destination: &str) -> Result<String> {
    let relative = relativize(original_path, source_prefix)?;
    if let Some(mut url) = crate::utils::parse_absolute_url(destination)
        && url.scheme() == "file"
    {
        url.path_segments_mut()
            .map_err(|()| DataFusionError::Plan(format!("Invalid file URI: {destination}")))?
            .pop_if_empty()
            .extend(relative.split('/'));
        return Ok(url.to_string());
    }
    Ok(combine_paths(destination, &relative))
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn path_helpers_match_iceberg_semantics() {
        assert_eq!(
            new_path(
                "s3://src/tbl/data/a.parquet",
                "s3://src/tbl",
                "s3://dst/tbl"
            )
            .expect("path"),
            "s3://dst/tbl/data/a.parquet"
        );
        assert_eq!(
            new_path(
                "s3://src/tbl/data/a.parquet",
                "s3://src/tbl/",
                "s3://dst/tbl/"
            )
            .expect("path"),
            "s3://dst/tbl/data/a.parquet"
        );
        assert_eq!(
            new_path("s3://src/tbl", "s3://src/tbl/", "s3://dst/tbl").expect("root"),
            "s3://dst/tbl"
        );
        assert_eq!(
            new_path("s3://src/tbl/", "s3://src/tbl", "s3://dst/tbl/").expect("root slash"),
            "s3://dst/tbl/"
        );
        assert!(new_path("s3://other/tbl/a.parquet", "s3://src/tbl", "s3://dst/tbl").is_err());
        assert_eq!(
            copy_plan_path(
                "s3://src/tbl/metadata/v1.metadata.json",
                "s3://src/tbl",
                "s3://stage/run1/"
            )
            .expect("staging"),
            "s3://stage/run1/metadata/v1.metadata.json"
        );
        assert_eq!(
            file_name("s3://src/tbl/metadata/v1.metadata.json"),
            "v1.metadata.json"
        );
        assert_eq!(file_name("v1.metadata.json"), "v1.metadata.json");
    }

    #[test]
    fn default_staging_escapes_literal_local_keys() -> Result<()> {
        let dir = metadata_directory("file:///tmp/src/meta%20files/v1.metadata.json")?;
        assert_eq!(dir, "file:///tmp/src/meta%2520files/");
        assert_eq!(
            copy_plan_path(
                "file:///tmp/src/meta%20files/m.avro",
                "file:///tmp/src",
                &dir
            )?,
            "file:///tmp/src/meta%2520files/meta%2520files/m.avro"
        );
        assert_eq!(
            copy_plan_path(
                "file:///tmp/src/data/p=a%20b/delete.parquet",
                "file:///tmp/src",
                &dir
            )?,
            "file:///tmp/src/meta%2520files/data/p=a%2520b/delete.parquet"
        );
        Ok(())
    }

    #[test]
    fn replace_metadata_paths_preserves_relative_table_location_properties()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let metadata: TableMetadata = serde_json::from_value(serde_json::json!({
            "format-version": 2,
            "location": "s3://src/tbl",
            "last-updated-ms": 1,
            "last-column-id": 0,
            "current-schema-id": 0,
            "schemas": [{"schema-id": 0, "type": "struct", "fields": []}],
            "properties": {
                "write.metadata.path": "custom_meta",
                "write.data.path": "custom_data"
            }
        }))?;
        let rewritten = replace_metadata_paths(&metadata, "s3://src/tbl", "s3://dst/tbl")?;
        assert_eq!(rewritten.location, "s3://dst/tbl");
        assert_eq!(
            rewritten
                .properties
                .get("write.metadata.path")
                .map(String::as_str),
            Some("custom_meta")
        );
        assert_eq!(
            rewritten
                .properties
                .get("write.data.path")
                .map(String::as_str),
            Some("custom_data")
        );

        // A parent-relative path stays valid when the parent directory is inside source_prefix.
        let mut sibling_metadata = metadata.clone();
        sibling_metadata.location = "s3://src/db/tbl".to_string();
        sibling_metadata
            .properties
            .insert("write.metadata.path".into(), "../shared_meta".into());
        sibling_metadata
            .properties
            .insert("write.data.path".into(), "../shared_data".into());
        let rewritten_sibling =
            replace_metadata_paths(&sibling_metadata, "s3://src/db", "s3://dst/db")?;
        assert_eq!(
            rewritten_sibling
                .properties
                .get("write.metadata.path")
                .map(String::as_str),
            Some("../shared_meta")
        );

        // Escaping source_prefix via `..` must be rejected.
        assert!(
            replace_metadata_paths(&sibling_metadata, "s3://src/db/tbl", "s3://dst/db/tbl")
                .is_err()
        );

        // Traversing above source_prefix and re-entering by leaf name breaks when the leaf changes.
        let mut leaf_reentry = metadata.clone();
        leaf_reentry.location = "s3://src/db/tbl".to_string();
        leaf_reentry
            .properties
            .insert("write.metadata.path".into(), "../tbl/custom_meta".into());
        assert!(
            replace_metadata_paths(&leaf_reentry, "s3://src/db/tbl", "s3://dst/db/tbl_new")
                .is_err()
        );

        // Root-anchored leading slash values are not table-relative on any platform.
        assert!(!is_relative_table_location_property(
            WRITE_METADATA_LOCATION_PROPERTY,
            "/shared_meta"
        ));
        assert!(!is_relative_table_location_property(
            WRITE_DATA_LOCATION_PROPERTY,
            "/shared_data"
        ));
        let mut root_anchored = metadata.clone();
        root_anchored
            .properties
            .insert("write.metadata.path".into(), "/shared_meta".into());
        assert!(replace_metadata_paths(&root_anchored, "s3://src/tbl", "s3://dst/tbl").is_err());

        Ok(())
    }

    #[test]
    fn resolve_loaded_table_root_checks_rest_uuid_and_rebinds_authority()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use datafusion::prelude::SessionContext;
        use object_store::memory::InMemory;
        use sail_common_datafusion::catalog::{
            CatalogProviderId, CatalogTableIdentity, CommitAuthority, LakehouseAuthority,
            LakehouseFormat, LakehouseOperation, MetadataPointerAuthority, ScanAuthority,
            TableLifecycle,
        };

        let session = SessionContext::new();
        let ctx = session.task_ctx();
        let friendly = Url::parse(
            "abfss://workspace@onelake.dfs.fabric.microsoft.com/item.Lakehouse/Tables/t/",
        )?;
        let guid = Url::parse("abfss://8f0c@onelake.dfs.fabric.microsoft.com/3a1d/Tables/t/")?;
        let friendly_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let guid_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        ctx.runtime_env()
            .register_object_store(&friendly, Arc::clone(&friendly_store));
        ctx.runtime_env()
            .register_object_store(&guid, Arc::clone(&guid_store));

        let table_uuid = Uuid::new_v4();
        let metadata: TableMetadata = serde_json::from_value(serde_json::json!({
            "format-version": 2,
            "table-uuid": table_uuid.to_string(),
            "location": guid.as_str(),
            "last-updated-ms": 1,
            "last-column-id": 0,
            "current-schema-id": 0,
            "schemas": [{"schema-id": 0, "type": "struct", "fields": []}]
        }))?;

        let make_context = |table_id: String| {
            LakehouseExecutionContext::catalog_table_context(
                CatalogProviderId("rest".to_string()),
                vec!["rest".to_string(), "db".to_string(), "t".to_string()],
                CatalogTableIdentity {
                    table_id: Some(table_id),
                    table_uri: Some(friendly.to_string()),
                },
                LakehouseOperation::Maintenance,
                LakehouseFormat::Iceberg,
                LakehouseAuthority::CatalogAuthoritative {
                    lifecycle: TableLifecycle::External,
                    pointer: MetadataPointerAuthority::IcebergRest,
                    commit: CommitAuthority::IcebergRestCommit,
                },
                ScanAuthority::ClientLakeSource,
            )
        };

        let store = StoreContext::new(Arc::clone(&friendly_store), &friendly)?;
        let mismatched = make_context(Uuid::new_v4().to_string());
        let err = resolve_loaded_table_root(&ctx, Some(&mismatched), &friendly, store, &metadata)
            .err()
            .expect("mismatched REST UUID must be rejected");
        assert!(err.to_string().contains("Catalog UUID"), "{err}");

        let store = StoreContext::new(friendly_store, &friendly)?;
        let matched = make_context(table_uuid.to_string());
        let (resolved_url, resolved_store) =
            resolve_loaded_table_root(&ctx, Some(&matched), &friendly, store, &metadata)?;
        assert_eq!(resolved_url, guid);
        assert!(Arc::ptr_eq(&resolved_store.base, &guid_store));
        Ok(())
    }

    #[test]
    fn csv_field_escaping_handles_commas_and_quotes() {
        assert_eq!(
            format_csv_field("s3://bucket/table/data/a.parquet"),
            "s3://bucket/table/data/a.parquet"
        );
        assert_eq!(
            format_csv_field("s3://bucket/src,warehouse/table/data/a.parquet"),
            "\"s3://bucket/src,warehouse/table/data/a.parquet\""
        );
        assert_eq!(
            format_csv_field("s3://bucket/a\"b/c.parquet"),
            "\"s3://bucket/a\"\"b/c.parquet\""
        );
    }

    #[test]
    fn position_delete_schema_uses_reserved_iceberg_field_ids() {
        let schema = position_delete_arrow_schema();
        assert_eq!(
            schema
                .field(0)
                .metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .map(String::as_str),
            Some("2147483546")
        );
        assert_eq!(
            schema
                .field(1)
                .metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .map(String::as_str),
            Some("2147483545")
        );
    }

    #[test]
    fn puffin_dv_rewrite_updates_referenced_data_file_and_enforces_budget() {
        let mut original = PUFFIN_MAGIC.to_vec();
        let blob_payload = b"dummy-roaring-bitmap-payload";
        let offset = original.len();
        original.extend_from_slice(blob_payload);
        append_puffin_footer(
            &mut original,
            vec![serde_json::json!({
                "type": "deletion-vector-v1",
                "fields": [2147483645],
                "snapshot-id": 1,
                "sequence-number": 1,
                "offset": offset,
                "length": blob_payload.len(),
                "properties": {
                    "referenced-data-file": "file:///src/tbl/data/00000.parquet",
                    "cardinality": "2",
                }
            })],
        )
        .expect("append footer");

        assert!(
            rewrite_puffin_dv_bytes(&original, "file:///src/tbl", "file:///dst/new_tbl", 16)
                .is_err()
        );

        let rewritten = rewrite_puffin_dv_bytes(
            &original,
            "file:///src/tbl",
            "file:///dst/new_tbl",
            MAX_OUTPUT_BYTES,
        )
        .expect("rewrite puffin");
        assert_eq!(&rewritten[..4], PUFFIN_MAGIC);
        assert_eq!(&rewritten[rewritten.len() - 4..], PUFFIN_MAGIC);
        assert_eq!(
            &rewritten[offset..offset + blob_payload.len()],
            blob_payload
        );

        let footer_size = i32::from_le_bytes(
            rewritten[rewritten.len() - 12..rewritten.len() - 8]
                .try_into()
                .expect("footer size"),
        ) as usize;
        let footer_start = rewritten.len() - 12 - footer_size;
        let footer: serde_json::Value =
            serde_json::from_slice(&rewritten[footer_start..rewritten.len() - 12])
                .expect("parse footer");
        assert_eq!(
            footer["blobs"][0]["properties"]["referenced-data-file"].as_str(),
            Some("file:///dst/new_tbl/data/00000.parquet")
        );
    }

    #[test]
    fn parquet_position_delete_rewrite_replaces_file_path_and_rejects_row_data() {
        let schema = Arc::new(position_delete_arrow_schema());
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![
                    "file:///src/tbl/data/00000.parquet",
                    "file:///src/tbl/data/00001.parquet",
                ])),
                Arc::new(Int64Array::from(vec![1, 5])),
            ],
        )
        .expect("batch");
        let mut buf = Vec::new();
        {
            let mut writer =
                ArrowWriter::try_new(&mut buf, Arc::clone(&schema), None).expect("writer");
            writer.write(&batch).expect("write");
            writer.close().expect("close");
        }
        let raw_bytes = Bytes::from(buf);

        assert!(
            rewrite_parquet_position_delete_bytes(
                &raw_bytes,
                "file:///src/tbl/data/del.parquet",
                "file:///src/tbl",
                "file:///dst/tbl",
                16,
            )
            .is_err()
        );

        let rewritten = rewrite_parquet_position_delete_bytes(
            &raw_bytes,
            "file:///src/tbl/data/del.parquet",
            "file:///src/tbl",
            "file:///dst/tbl",
            MAX_OUTPUT_BYTES,
        )
        .expect("rewrite");
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(rewritten))
            .expect("reader builder")
            .build()
            .expect("reader");
        let batches: Vec<RecordBatch> = reader.map(|b| b.expect("batch")).collect();
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0]
                .schema()
                .field(1)
                .metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .map(String::as_str),
            Some("2147483545")
        );
        let paths = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string array");
        let positions = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64 array");
        assert_eq!(paths.value(0), "file:///dst/tbl/data/00000.parquet");
        assert_eq!(paths.value(1), "file:///dst/tbl/data/00001.parquet");
        assert_eq!(positions.value(0), 1);
        assert_eq!(positions.value(1), 5);
    }

    #[test]
    fn parquet_position_delete_rewrite_preserves_valid_empty_parquet() {
        let schema = Arc::new(position_delete_arrow_schema());
        let mut buf = Vec::new();
        {
            let writer = ArrowWriter::try_new(&mut buf, Arc::clone(&schema), None).expect("writer");
            writer.close().expect("close");
        }
        let rewritten = rewrite_parquet_position_delete_bytes(
            &Bytes::from(buf),
            "file:///src/tbl/data/empty_del.parquet",
            "file:///src/tbl",
            "file:///dst/tbl",
            MAX_OUTPUT_BYTES,
        )
        .expect("rewrite empty");
        assert!(!rewritten.is_empty());
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(rewritten))
            .expect("valid parquet footer")
            .build()
            .expect("reader");
        let total_rows: usize = reader.map(|b| b.expect("batch").num_rows()).sum();
        assert_eq!(total_rows, 0);
    }

    #[test]
    fn staging_relative_append_preserves_literal_partition_escapes() {
        let base = ObjectPath::from("tmp/staging dir");
        let full =
            append_literal_object_relative(&base, "data/p=a%2Fb/del.parquet").expect("append");
        assert_eq!(full.as_ref(), "tmp/staging dir/data/p=a%2Fb/del.parquet");
    }

    #[test]
    fn rewrite_path_bounds_drops_truncated_and_out_of_prefix_bounds() {
        let mut df = DataFile {
            content: DataContentType::PositionDeletes,
            file_path: "file:///tmp/tbl/data/del.parquet".to_string(),
            file_format: DataFileFormat::Parquet,
            partition: Vec::new(),
            record_count: 1,
            file_size_in_bytes: 100,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::from([(
                POS_DELETE_FILE_PATH_FIELD_ID,
                Datum::new(
                    PrimitiveType::String,
                    PrimitiveLiteral::String("file:///tmp/tbl/data/00000.parquet".to_string()),
                ),
            )]),
            upper_bounds: HashMap::from([(
                POS_DELETE_FILE_PATH_FIELD_ID,
                Datum::new(
                    PrimitiveType::String,
                    PrimitiveLiteral::String("file:///tmp/tbl0".to_string()),
                ),
            )]),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: Vec::new(),
            equality_ids: Vec::new(),
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: 0,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };

        rewrite_path_bounds(&mut df, "file:///tmp/tbl", "file:///dst/tbl");

        assert_eq!(
            df.lower_bounds.get(&POS_DELETE_FILE_PATH_FIELD_ID),
            Some(&Datum::new(
                PrimitiveType::String,
                PrimitiveLiteral::String("file:///dst/tbl/data/00000.parquet".to_string()),
            ))
        );
        assert!(
            !df.upper_bounds.contains_key(&POS_DELETE_FILE_PATH_FIELD_ID),
            "Spark truncate(16) upper bound must be removed instead of failing"
        );

        // Out-of-prefix lower bound is also removed rather than left stale.
        df.lower_bounds.insert(
            POS_DELETE_FILE_PATH_FIELD_ID,
            Datum::new(
                PrimitiveType::String,
                PrimitiveLiteral::String("file:///other/data/00000.parquet".to_string()),
            ),
        );
        rewrite_path_bounds(&mut df, "file:///tmp/tbl", "file:///dst/tbl");
        assert!(!df.lower_bounds.contains_key(&POS_DELETE_FILE_PATH_FIELD_ID));
    }

    #[test]
    fn puffin_dv_rewrite_rejects_out_of_prefix_referenced_data_file() {
        let mut original = PUFFIN_MAGIC.to_vec();
        let blob_payload = b"dummy-roaring-bitmap-payload";
        let offset = original.len();
        original.extend_from_slice(blob_payload);
        append_puffin_footer(
            &mut original,
            vec![serde_json::json!({
                "type": "deletion-vector-v1",
                "fields": [2147483645],
                "snapshot-id": 1,
                "sequence-number": 1,
                "offset": offset,
                "length": blob_payload.len(),
                "properties": {
                    "referenced-data-file": "file:///other/tbl/data/00000.parquet",
                    "cardinality": "1",
                }
            })],
        )
        .expect("append footer");

        let err = rewrite_puffin_dv_bytes(
            &original,
            "file:///src/tbl",
            "file:///dst/new_tbl",
            MAX_OUTPUT_BYTES,
        )
        .expect_err("out-of-prefix referenced-data-file must fail loudly");
        assert!(
            err.to_string().contains("does not start with"),
            "unexpected error: {err}"
        );
    }
}
