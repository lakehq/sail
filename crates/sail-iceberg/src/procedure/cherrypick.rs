// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result, exec_datafusion_err, not_impl_err, plan_err};
use futures::{StreamExt, TryStreamExt, stream};
use url::Url;

use super::manifest::{
    MAX_ENTRIES, MAX_INPUT_BYTES, MAX_OUTPUT_BYTES, missing_counts, populate_counts, read_entries,
};
use super::snapshot::operation::{
    PreparedSnapshotOperation, ancestor_chain, main_snapshot_id, prepare_main_reference_update,
    snapshot_change_batch,
};
use crate::io::{
    DEFAULT_MANIFEST_FETCH_CONCURRENCY, ManifestReadBudget, StoreContext,
    load_snapshot_manifest_list_with_budget,
};
use crate::operations::snapshot::assign_manifest_row_ids;
use crate::operations::write::partition::build_partition_dir;
use crate::spec::delete_index::PartitionKey;
use crate::spec::manifest_list::{ManifestListWriteContext, ManifestListWriter};
use crate::spec::partition::UnboundPartitionSpec;
use crate::spec::schema::Schema;
use crate::spec::snapshots::summary as keys;
use crate::spec::{
    DataContentType, DataFile, FormatVersion, ManifestContentType, ManifestEntry, ManifestFile,
    ManifestStatus, ManifestWriter, Operation, Snapshot, SnapshotBuilder, Summary, TableMetadata,
    TableRequirement, TableUpdate,
};
use crate::table::files::inherit_manifest_entries;

const STAGED_WAP_ID: &str = "wap.id";

pub(crate) enum CherryPick {
    Snapshot(i64),
    Wap(String),
}

impl CherryPick {
    pub(super) fn resolve<'a>(&self, metadata: &'a TableMetadata) -> Result<&'a Snapshot> {
        match self {
            Self::Snapshot(id) => metadata
                .snapshots
                .iter()
                .find(|s| s.snapshot_id == *id)
                .ok_or_else(|| {
                    DataFusionError::Plan(format!("Cannot cherry-pick unknown snapshot ID: {id}"))
                }),
            Self::Wap(id) => {
                let mut matches = metadata
                    .snapshots
                    .iter()
                    .filter(|s| s.summary.additional_properties.get(STAGED_WAP_ID) == Some(id));
                let snapshot = matches.next().ok_or_else(|| {
                    DataFusionError::Plan(format!("Cannot apply unknown WAP ID '{id}'"))
                })?;
                if matches.next().is_some() {
                    return plan_err!(
                        "Cannot apply non-unique WAP ID. Found multiple snapshots with WAP ID '{id}'"
                    );
                }
                Ok(snapshot)
            }
        }
    }
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/CherryPickOperation.java#L67-L213
pub(super) async fn prepare(
    store: &StoreContext,
    url: &Url,
    metadata: &TableMetadata,
    source: &Snapshot,
    schema: SchemaRef,
    catalog_commit: bool,
) -> Result<PreparedSnapshotOperation> {
    let id = source.snapshot_id;
    let current = main_snapshot_id(metadata);
    let ancestors = current
        .map(|id| ancestor_chain(metadata, id))
        .transpose()?
        .unwrap_or_default();
    let props = &source.summary.additional_properties;
    let dynamic = source.summary.operation == Operation::Overwrite
        && props
            .get(keys::REPLACE_PARTITIONS)
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let fast_forward = current == source.parent_snapshot_id;
    if dynamic
        && source
            .parent_snapshot_id
            .is_some_and(|id| !ancestors.iter().any(|s| s.snapshot_id == id))
    {
        return plan_err!(
            "Cannot cherry-pick overwrite not based on an ancestor of the current state: {id}"
        );
    }
    if source.summary.operation == Operation::Append || dynamic {
        if let Some(wap) = props.get(STAGED_WAP_ID).filter(|v| !v.is_empty())
            && ancestors.iter().any(|s| {
                [STAGED_WAP_ID, keys::PUBLISHED_WAP_ID]
                    .iter()
                    .any(|k| s.summary.additional_properties.get(*k) == Some(wap))
            })
        {
            return plan_err!(
                "Duplicate request to cherry pick wap id that was published already: {wap}"
            );
        }
    } else if !fast_forward {
        return plan_err!(
            "Cannot cherry-pick snapshot {id}: not append, dynamic overwrite, or fast-forward"
        );
    }
    if fast_forward {
        let output = snapshot_change_batch(schema, Some(id), id, false)?;
        return prepare_main_reference_update(metadata, current, id, output);
    }
    let source_id = id.to_string();
    for ancestor in &ancestors {
        if ancestor.snapshot_id == id {
            return plan_err!("Cannot cherrypick snapshot {id}: already an ancestor");
        }
        if ancestor
            .summary
            .additional_properties
            .get(keys::SOURCE_SNAPSHOT_ID)
            == Some(&source_id)
        {
            return plan_err!(
                "Cannot cherrypick snapshot {id}: already picked to create ancestor {}",
                ancestor.snapshot_id
            );
        }
    }

    if !metadata.encryption_keys.is_empty() {
        return not_impl_err!("Cherry-pick cannot write encrypted Iceberg metadata");
    }
    let snapshot_id = crate::utils::snapshot_id::generate_unique_snapshot_id(metadata);
    let sequence_number = match metadata.format_version {
        FormatVersion::V1 => 0,
        _ => metadata
            .last_sequence_number
            .checked_add(1)
            .ok_or_else(|| exec_datafusion_err!("Iceberg sequence number overflow"))?,
    };
    let output = snapshot_change_batch(schema, Some(id), snapshot_id, false)?;
    let mut prepared = prepare_main_reference_update(metadata, current, snapshot_id, output)?;
    let mut replay = Replay::new(
        url,
        &metadata.properties,
        ManifestListWriteContext {
            version: metadata.format_version,
            snapshot_id,
            parent_snapshot_id: current,
            sequence_number,
            first_row_id: (metadata.format_version == FormatVersion::V3)
                .then_some(metadata.next_row_id.unwrap_or(0)),
        },
        metadata
            .properties
            .get("write.summary.partition-limit")
            .and_then(|s| s.parse().ok())
            .unwrap_or(0),
    );
    replay.pick_changes(store, source, dynamic).await?;
    if dynamic {
        for ancestor in ancestors
            .iter()
            .take_while(|s| Some(s.snapshot_id) != source.parent_snapshot_id)
        {
            replay.validate_partitions(store, ancestor).await?;
        }
    }
    replay
        .apply_to_parent(
            store,
            ancestors.first().copied(),
            metadata.last_sequence_number,
        )
        .await?;
    let mut summary = replay.summary(source, ancestors.first().copied());
    summary = summary.with_property(keys::SOURCE_SNAPSHOT_ID, source_id);
    if let Some(wap) = props.get(STAGED_WAP_ID) {
        summary = summary.with_property(keys::PUBLISHED_WAP_ID, wap);
    }
    let list_filename = format!("snap-{snapshot_id}-{}.avro", uuid::Uuid::new_v4());
    let (list_path, manifest_list_uri) =
        crate::physical_plan::write_location::resolve_same_store_metadata_artifact(
            &metadata.properties,
            url,
            &list_filename,
        )?;
    let mut snapshot = SnapshotBuilder::new()
        .with_snapshot_id(snapshot_id)
        .with_schema_id(metadata.current_schema_id)
        .with_sequence_number(sequence_number)
        .with_manifest_list(manifest_list_uri)
        .with_summary(summary);
    if let Some(parent) = current {
        snapshot = snapshot.with_parent_snapshot_id(parent);
    }
    if let Some(start) = replay.context.first_row_id {
        let next = assign_manifest_row_ids(&mut replay.manifests, start)
            .map_err(DataFusionError::Execution)?;
        snapshot = snapshot
            .with_first_row_id(start)
            .with_added_rows(next - start);
    }
    prepared.staged_files = replay.finish(list_path)?;
    prepared.updates.insert(
        0,
        TableUpdate::AddSnapshot {
            snapshot: snapshot.build().map_err(DataFusionError::Execution)?,
        },
    );
    prepared
        .requirements
        .push(TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: metadata.current_schema_id,
        });
    if catalog_commit {
        // REST has no assert-snapshot-exists requirement. Setting a tag validates
        // its target while applying the updates; removing it in the same commit
        // leaves the table's refs unchanged. A concurrent expiration must win or
        // lose atomically with the publication that reuses the source files.
        let guard = format!("sail-cherrypick-{}", uuid::Uuid::new_v4());
        prepared
            .requirements
            .push(TableRequirement::RefSnapshotIdMatch {
                r#ref: guard.clone(),
                snapshot_id: None,
            });
        prepared.updates.insert(
            0,
            TableUpdate::SetSnapshotRef {
                ref_name: guard.clone(),
                reference: crate::spec::SnapshotReference {
                    snapshot_id: id,
                    retention: crate::spec::snapshots::SnapshotRetention::Tag {
                        max_ref_age_ms: None,
                    },
                },
            },
        );
        prepared
            .updates
            .push(TableUpdate::RemoveSnapshotRef { ref_name: guard });
    }
    Ok(prepared)
}
// SPDX-SnippetEnd

struct Replay<'a> {
    url: &'a Url,
    properties: &'a HashMap<String, String>,
    context: ManifestListWriteContext,
    input: ManifestReadBudget,
    remaining_output_bytes: usize,
    manifests: Vec<ManifestFile>,
    artifacts: Vec<(String, Vec<u8>)>,
    deleted_paths: HashSet<String>,
    partitions: HashSet<PartitionKey>,
    partition_metrics: HashMap<String, HashMap<&'static str, u64>>,
    partition_limit: usize,
    metrics: HashMap<&'static str, u64>,
    replaced_manifests: usize,
}

impl<'a> Replay<'a> {
    fn new(
        url: &'a Url,
        properties: &'a HashMap<String, String>,
        context: ManifestListWriteContext,
        partition_limit: usize,
    ) -> Self {
        Self {
            url,
            properties,
            context,
            partition_limit,
            input: ManifestReadBudget::new(MAX_INPUT_BYTES, MAX_ENTRIES),
            remaining_output_bytes: MAX_OUTPUT_BYTES,
            manifests: Vec::new(),
            artifacts: Vec::new(),
            deleted_paths: HashSet::new(),
            partitions: HashSet::new(),
            partition_metrics: HashMap::new(),
            metrics: HashMap::new(),
            replaced_manifests: 0,
        }
    }

    fn finish(mut self, list_path: String) -> Result<Vec<(String, Vec<u8>)>> {
        let mut list = ManifestListWriter::new();
        for manifest in self.manifests {
            list.append(manifest);
        }
        let bytes = list
            .to_bytes_with_context_and_limit(self.context, self.remaining_output_bytes)
            .map_err(DataFusionError::Execution)?;
        self.artifacts.push((list_path, bytes));
        Ok(self.artifacts)
    }

    async fn manifest_list(
        &self,
        store: &StoreContext,
        snapshot: &Snapshot,
    ) -> Result<Vec<ManifestFile>> {
        if snapshot.key_id.is_some() {
            return not_impl_err!("Cherry-pick cannot read encrypted Iceberg manifest lists");
        }
        Ok(
            load_snapshot_manifest_list_with_budget(store, snapshot, &self.input)
                .await?
                .into_entries(),
        )
    }

    async fn pick_changes(
        &mut self,
        store: &StoreContext,
        source: &Snapshot,
        dynamic: bool,
    ) -> Result<()> {
        let mut added_paths = HashSet::new();
        let descriptors: Vec<_> = self
            .manifest_list(store, source)
            .await?
            .into_iter()
            .filter(|m| {
                m.content == ManifestContentType::Data && m.added_snapshot_id == source.snapshot_id
            })
            .collect();
        for batch in descriptors.chunks(DEFAULT_MANIFEST_FETCH_CONCURRENCY) {
            let loaded = futures::future::try_join_all(
                batch
                    .iter()
                    .map(|descriptor| read_entries(store, descriptor, &self.input)),
            )
            .await?;
            for (mut header, entries, _) in loaded {
                header.format_version = self.context.version;
                let spec = UnboundPartitionSpec::from(&header.partition_spec);
                let schema = header.schema.clone();
                let mut writer = ManifestWriter::new(Some(self.context.snapshot_id), None, header);
                let mut has_additions = false;
                for mut entry in entries {
                    match entry.status {
                        ManifestStatus::Added
                            if added_paths.insert((
                                entry.data_file.partition_spec_id,
                                entry.data_file.file_path.clone(),
                            )) =>
                        {
                            // Replayed additions inherit fresh row IDs from the publishing snapshot.
                            entry.data_file.first_row_id = None;
                            self.record(&entry.data_file, true, &spec, &schema)?;
                            entry.status = ManifestStatus::Added;
                            entry.snapshot_id = Some(self.context.snapshot_id);
                            entry.sequence_number = None;
                            entry.file_sequence_number = None;
                            writer.add_entry(entry);
                            has_additions = true;
                        }
                        ManifestStatus::Deleted if dynamic => {
                            self.deleted_paths.insert(entry.data_file.file_path);
                        }
                        _ => {}
                    }
                }
                if has_additions {
                    self.write_manifest(writer)?;
                }
            }
        }
        Ok(())
    }

    async fn validate_partitions(&mut self, store: &StoreContext, since: &Snapshot) -> Result<()> {
        let manifests: Vec<_> = self
            .manifest_list(store, since)
            .await?
            .into_iter()
            .filter(|m| {
                m.content == ManifestContentType::Data && m.added_snapshot_id == since.snapshot_id
            })
            .collect();
        let load_futures: Vec<_> = manifests
            .into_iter()
            .map(|manifest| {
                let input = &self.input;
                async move {
                    let (header, mut entries, _) = input
                        .read_manifest(store, &manifest.manifest_path, |entry, _| Ok(entry))
                        .await?;
                    inherit_manifest_entries(&manifest, header.format_version, &mut entries)?;
                    Ok::<_, DataFusionError>(entries)
                }
            })
            .collect();
        let mut loaded = stream::iter(load_futures).buffered(DEFAULT_MANIFEST_FETCH_CONCURRENCY);
        while let Some(entries) = loaded.try_next().await? {
            for entry in entries {
                let file = entry.data_file;
                if entry.status == ManifestStatus::Added
                    && self
                        .partitions
                        .contains(&PartitionKey::new(file.partition_spec_id, &file.partition))
                {
                    return plan_err!(
                        "Cannot cherry-pick replace partitions with changed partition: {:?}",
                        file.partition
                    );
                }
            }
        }
        Ok(())
    }

    async fn apply_to_parent(
        &mut self,
        store: &StoreContext,
        parent: Option<&Snapshot>,
        last_sequence: i64,
    ) -> Result<()> {
        let deleted_paths = std::mem::take(&mut self.deleted_paths);
        let mut missing = deleted_paths.clone();
        let parents = match parent {
            Some(snapshot) => self.manifest_list(store, snapshot).await?,
            None => Vec::new(),
        };
        let (data, deletes): (Vec<_>, Vec<_>) = parents
            .into_iter()
            .partition(|m| m.content == ManifestContentType::Data);
        let data_may_remove = !deleted_paths.is_empty();
        self.filter_manifests(
            store,
            data,
            |_| data_may_remove,
            |entry| {
                let path = &entry.data_file.file_path;
                missing.remove(path);
                deleted_paths.contains(path)
            },
        )
        .await?;
        if !missing.is_empty() {
            return plan_err!(
                "Cannot cherry-pick overwrite: missing required files to delete: {missing:?}"
            );
        }
        let min_sequence = self
            .manifests
            .iter()
            .map(|m| m.min_sequence_number)
            .fold(last_sequence, i64::min);
        self.filter_manifests(
            store,
            deletes,
            |descriptor| descriptor.min_sequence_number < min_sequence || !deleted_paths.is_empty(),
            |entry| {
                entry
                    .sequence_number
                    .is_some_and(|seq| seq > 0 && seq < min_sequence)
                    || (entry.data_file.is_deletion_vector()
                        && entry
                            .data_file
                            .referenced_data_file
                            .as_ref()
                            .is_some_and(|path| deleted_paths.contains(path)))
            },
        )
        .await?;
        Ok(())
    }

    async fn filter_manifests(
        &mut self,
        store: &StoreContext,
        descriptors: Vec<ManifestFile>,
        may_remove: impl Fn(&ManifestFile) -> bool,
        mut remove: impl FnMut(&ManifestEntry) -> bool,
    ) -> Result<()> {
        let version = self.context.version;
        let mut to_read = Vec::new();
        for descriptor in descriptors {
            if descriptor.added_files_count == Some(0) && descriptor.existing_files_count == Some(0)
            {
                continue;
            }
            let fill_counts = version != FormatVersion::V1 && missing_counts(&descriptor);
            if !may_remove(&descriptor) && !fill_counts {
                self.manifests.push(descriptor);
                continue;
            }
            to_read.push((descriptor, fill_counts));
        }
        for batch in to_read.chunks_mut(DEFAULT_MANIFEST_FETCH_CONCURRENCY) {
            let loaded = futures::future::try_join_all(
                batch
                    .iter()
                    .map(|(descriptor, _)| read_entries(store, descriptor, &self.input)),
            )
            .await?;
            for ((descriptor, fill_counts), (mut header, entries, _)) in
                batch.iter_mut().zip(loaded)
            {
                if *fill_counts {
                    populate_counts(descriptor, &entries)?;
                }
                let (deleted, kept): (Vec<_>, Vec<_>) = entries
                    .into_iter()
                    .filter(|e| e.status != ManifestStatus::Deleted)
                    .partition(&mut remove);
                if deleted.is_empty() {
                    self.manifests.push(descriptor.clone());
                    continue;
                }
                header.format_version = self.context.version;
                let spec = UnboundPartitionSpec::from(&header.partition_spec);
                let schema = header.schema.clone();
                let mut writer = ManifestWriter::new(Some(self.context.snapshot_id), None, header);
                for entry in kept {
                    writer
                        .add_existing_entry(entry)
                        .map_err(DataFusionError::Execution)?;
                }
                for entry in deleted {
                    self.record(&entry.data_file, false, &spec, &schema)?;
                    writer
                        .add_deleted_entry(entry)
                        .map_err(DataFusionError::Execution)?;
                }
                self.replaced_manifests += 1;
                self.write_manifest(writer)?;
            }
        }
        Ok(())
    }

    fn write_manifest(&mut self, writer: ManifestWriter) -> Result<()> {
        let filename = format!("{}.avro", uuid::Uuid::new_v4());
        let (path, manifest_uri) =
            crate::physical_plan::write_location::resolve_same_store_metadata_artifact(
                self.properties,
                self.url,
                &filename,
            )?;
        let bytes = writer
            .to_avro_bytes_with_limit(self.remaining_output_bytes)
            .map_err(DataFusionError::Execution)?;
        let mut descriptor = writer
            .into_manifest_file(
                manifest_uri,
                self.context.sequence_number,
                self.context.snapshot_id,
            )
            .map_err(DataFusionError::Execution)?;
        descriptor.manifest_length = bytes.len() as i64;
        self.manifests.push(descriptor);
        self.remaining_output_bytes -= bytes.len();
        self.artifacts.push((path, bytes));
        Ok(())
    }

    fn record(
        &mut self,
        file: &DataFile,
        added: bool,
        spec: &UnboundPartitionSpec,
        schema: &Schema,
    ) -> Result<()> {
        self.partitions
            .insert(PartitionKey::new(file.partition_spec_id, &file.partition));
        let path = build_partition_dir(spec, schema, &file.partition)
            .map_err(DataFusionError::Execution)?;
        let include_details =
            self.partition_metrics.len() <= self.partition_limit && self.partition_limit > 0;
        let partition = self.partition_metrics.entry(path).or_default();
        let mut count = |key, value| -> Result<()> {
            let n = self.metrics.entry(key).or_default();
            *n = n
                .checked_add(value)
                .ok_or_else(|| exec_datafusion_err!("Iceberg snapshot summary overflow: {key}"))?;
            if include_details {
                *partition.entry(key).or_default() += value;
            }
            Ok(())
        };
        let bytes = match file.content_size_in_bytes {
            Some(size) => u64::try_from(size)
                .map_err(|_| exec_datafusion_err!("Invalid Iceberg delete content size"))?,
            None => file.file_size_in_bytes,
        };
        if added {
            count("added-files-size", bytes)?;
            count(keys::ADDED_DATA_FILES, 1)?;
            return count(keys::ADDED_RECORDS, file.record_count);
        }
        count(keys::REMOVED_FILES_SIZE, bytes)?;
        match file.content {
            DataContentType::Data => {
                count(keys::DELETED_DATA_FILES, 1)?;
                count(keys::DELETED_RECORDS, file.record_count)
            }
            DataContentType::PositionDeletes => {
                count(keys::REMOVED_DELETE_FILES, 1)?;
                count(
                    if file.is_deletion_vector() {
                        keys::REMOVED_DVS
                    } else {
                        keys::REMOVED_POSITION_DELETE_FILES
                    },
                    1,
                )?;
                count(keys::REMOVED_POSITION_DELETES, file.record_count)
            }
            DataContentType::EqualityDeletes => {
                count(keys::REMOVED_DELETE_FILES, 1)?;
                count(keys::REMOVED_EQUALITY_DELETE_FILES, 1)?;
                count(keys::REMOVED_EQUALITY_DELETES, file.record_count)
            }
        }
    }

    fn summary(&self, source: &Snapshot, parent: Option<&Snapshot>) -> Summary {
        let mut summary = Summary::new(source.summary.operation.clone())
            .with_property("changed-partition-count", self.partition_metrics.len())
            .with_property("manifests-created", self.artifacts.len())
            .with_property(
                "manifests-kept",
                self.manifests.len() - self.artifacts.len(),
            )
            .with_property("manifests-replaced", self.replaced_manifests);
        if !self.partition_metrics.is_empty()
            && self.partition_metrics.len() <= self.partition_limit
        {
            summary = summary.with_property("partition-summaries-included", true);
            for (path, metrics) in &self.partition_metrics {
                if path.is_empty() {
                    continue;
                }
                let counts = [
                    keys::ADDED_DATA_FILES,
                    keys::DELETED_DATA_FILES,
                    keys::REMOVED_EQUALITY_DELETE_FILES,
                    keys::REMOVED_POSITION_DELETE_FILES,
                    keys::REMOVED_DELETE_FILES,
                    keys::REMOVED_DVS,
                    keys::ADDED_RECORDS,
                    keys::DELETED_RECORDS,
                    "added-files-size",
                    keys::REMOVED_FILES_SIZE,
                    keys::REMOVED_POSITION_DELETES,
                    keys::REMOVED_EQUALITY_DELETES,
                ]
                .into_iter()
                .filter_map(|key| {
                    metrics
                        .get(key)
                        .filter(|n| **n > 0)
                        .map(|value| format!("{key}={value}"))
                })
                .collect::<Vec<_>>()
                .join(",");
                summary = summary.with_property(format!("partitions.{path}"), counts);
            }
        }
        for (&key, &value) in &self.metrics {
            if value > 0 {
                summary = summary.with_property(key, value);
            }
        }
        for (total, added, removed) in [
            (
                keys::TOTAL_DATA_FILES,
                keys::ADDED_DATA_FILES,
                keys::DELETED_DATA_FILES,
            ),
            (
                keys::TOTAL_RECORDS,
                keys::ADDED_RECORDS,
                keys::DELETED_RECORDS,
            ),
            (
                keys::TOTAL_FILES_SIZE,
                "added-files-size",
                keys::REMOVED_FILES_SIZE,
            ),
            (
                keys::TOTAL_DELETE_FILES,
                keys::ADDED_DELETE_FILES,
                keys::REMOVED_DELETE_FILES,
            ),
            (
                keys::TOTAL_POSITION_DELETES,
                keys::ADDED_POSITION_DELETES,
                keys::REMOVED_POSITION_DELETES,
            ),
            (
                keys::TOTAL_EQUALITY_DELETES,
                keys::ADDED_EQUALITY_DELETES,
                keys::REMOVED_EQUALITY_DELETES,
            ),
        ] {
            let previous = match parent {
                None => Some(0_u64),
                Some(s) => s
                    .summary
                    .additional_properties
                    .get(total)
                    .and_then(|v| v.parse().ok()),
            };
            if let Some(value) = previous
                .and_then(|n| n.checked_add(self.metrics.get(added).copied().unwrap_or(0)))
                .and_then(|n| n.checked_sub(self.metrics.get(removed).copied().unwrap_or(0)))
            {
                summary = summary.with_property(total, value);
            }
        }
        summary
    }
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use object_store::ObjectStoreExt;
    use object_store::path::Path;

    use super::*;
    use crate::procedure::rewrite_manifests::tests::{entry, rewrite_fixture};

    fn replay(url: &Url, version: FormatVersion) -> Replay<'_> {
        static EMPTY_PROPERTIES: std::sync::LazyLock<HashMap<String, String>> =
            std::sync::LazyLock::new(HashMap::new);
        Replay::new(
            url,
            &EMPTY_PROPERTIES,
            ManifestListWriteContext {
                version,
                snapshot_id: 20,
                parent_snapshot_id: Some(10),
                sequence_number: 1,
                first_row_id: None,
            },
            0,
        )
    }

    #[tokio::test]
    async fn replay_shares_input_budget_across_reads() {
        let version = FormatVersion::V2;
        let (store, url, metadata, descriptors) = rewrite_fixture(
            version,
            vec![(0, vec![entry(1, version)]), (0, vec![entry(2, version)])],
            false,
        )
        .await;
        let snapshot = metadata.current_snapshot().expect("source");
        let list_size = store
            .prefixed
            .head(&Path::from(snapshot.manifest_list()))
            .await
            .expect("list size")
            .size;
        let source_size = list_size
            + descriptors
                .iter()
                .map(|d| d.manifest_length as u64)
                .sum::<u64>();

        // Two descriptors and two file entries exactly exhaust the source allowance.
        let mut pick = replay(&url, version);
        pick.input = ManifestReadBudget::new(source_size, 4);
        pick.pick_changes(&store, snapshot, false)
            .await
            .expect("exact budget");
        for (bytes, entries, error) in [
            (list_size - 1, 4, "Manifest input byte limit exceeded"),
            (list_size, 1, "Manifest entry limit exceeded"),
            (source_size - 1, 4, "Manifest input byte limit exceeded"),
            (source_size, 3, "Manifest entry limit exceeded"),
        ] {
            let mut pick = replay(&url, version);
            pick.input = ManifestReadBudget::new(bytes, entries);
            let err = pick
                .pick_changes(&store, snapshot, false)
                .await
                .expect_err("bounded source");
            assert!(err.to_string().contains(error), "{err}");
        }
        let mut pick = replay(&url, version);
        pick.input = ManifestReadBudget::new(source_size + list_size, 6);
        pick.pick_changes(&store, snapshot, true)
            .await
            .expect("source");
        let err = pick
            .validate_partitions(&store, snapshot)
            .await
            .expect_err("bounded history");
        assert!(
            err.to_string()
                .contains("Manifest input byte limit exceeded"),
            "{err}"
        );

        let mut pick = replay(&url, version);
        pick.input = ManifestReadBudget::new(u64::MAX, 6);
        pick.pick_changes(&store, snapshot, true)
            .await
            .expect("source");
        pick.deleted_paths.insert("data/1.parquet".into());
        let err = pick
            .apply_to_parent(&store, Some(snapshot), 1)
            .await
            .expect_err("bounded parent");
        assert!(
            err.to_string().contains("Manifest entry limit exceeded"),
            "{err}"
        );

        // Always charge the object size even if a descriptor understates it.
        let mut descriptor = descriptors[0].clone();
        descriptor.manifest_length = 0;
        let budget = ManifestReadBudget::new(1, 1);
        let err = read_entries(&store, &descriptor, &budget)
            .await
            .expect_err("actual size");
        assert!(
            err.to_string()
                .contains("Manifest input byte limit exceeded"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn inline_v1_manifest_reads_consume_replay_budget() {
        let version = FormatVersion::V1;
        let (store, url, metadata, descriptors) =
            rewrite_fixture(version, vec![(0, vec![entry(1, version)])], false).await;
        let mut snapshot = metadata.current_snapshot().expect("source").clone();
        snapshot.manifest_list.clear();
        snapshot.manifests = Some(vec![descriptors[0].manifest_path.clone()]);
        snapshot.snapshot_id = 11; // The fixture's ADDED entry identifies its writer.
        let size = descriptors[0].manifest_length as u64;
        for (bytes, entries, error) in [
            (2 * size, 3, None),
            (0, 0, Some("Manifest entry limit exceeded")),
            (2 * size - 1, 3, Some("Manifest input byte limit exceeded")),
            (2 * size, 2, Some("Manifest entry limit exceeded")),
        ] {
            let mut pick = replay(&url, version);
            pick.input = ManifestReadBudget::new(bytes, entries);
            let result = pick.pick_changes(&store, &snapshot, false).await;
            if let Some(error) = error {
                let err = result.expect_err("bounded inline manifests");
                assert!(err.to_string().contains(error), "{err}");
            } else {
                result.expect("inline descriptors and replayed entries fit");
                assert_eq!(pick.artifacts.len(), 1);
            }
        }
    }

    #[tokio::test]
    async fn replay_stops_fetching_manifests_when_output_budget_is_exhausted() {
        let version = FormatVersion::V2;
        let count = DEFAULT_MANIFEST_FETCH_CONCURRENCY + 1;
        let inputs = (1..=count)
            .map(|i| (0, vec![entry(i as i64, version)]))
            .collect();
        let (store, url, metadata, _) = rewrite_fixture(version, inputs, false).await;
        let snapshot = metadata.current_snapshot().expect("source");
        for parent in [false, true] {
            let mut pick = replay(&url, version);
            // Allow the full list and all file entries, but fail the first output write.
            pick.input = ManifestReadBudget::new(u64::MAX, count * 2);
            pick.remaining_output_bytes = 0;
            let result = if parent {
                pick.deleted_paths.insert("data/1.parquet".into());
                pick.apply_to_parent(&store, Some(snapshot), 1).await
            } else {
                pick.pick_changes(&store, snapshot, false).await
            };
            let err = result.expect_err("first manifest should exceed the output budget");
            assert!(
                err.to_string()
                    .contains("Manifest output byte limit exceeded"),
                "{err}"
            );
            assert!(pick.input.remaining_entries().expect("input budget") > 0);
        }
    }

    #[tokio::test]
    async fn replay_shares_output_budget_with_final_manifest_list() {
        let version = FormatVersion::V2;
        let (store, url, metadata, _) = rewrite_fixture(
            version,
            vec![(0, vec![entry(1, version)]), (0, vec![entry(2, version)])],
            false,
        )
        .await;
        let source = metadata.current_snapshot().expect("source");
        let mut pick = replay(&url, version);
        pick.pick_changes(&store, source, false)
            .await
            .expect("source");
        let artifacts = pick.finish("list".into()).expect("output");
        assert_eq!(artifacts.len(), 3);
        let manifests_size: usize = artifacts[..2].iter().map(|(_, bytes)| bytes.len()).sum();
        let total = manifests_size + artifacts[2].1.len();
        for limit in [manifests_size - 1, total - 1, total] {
            let mut pick = replay(&url, version);
            pick.remaining_output_bytes = limit;
            let result = pick.pick_changes(&store, source, false).await;
            if limit < manifests_size {
                let err = result.expect_err("second manifest exceeds remaining budget");
                assert!(
                    err.to_string()
                        .contains("Manifest output byte limit exceeded"),
                    "{err}"
                );
                assert_eq!(pick.artifacts.len(), 1);
                continue;
            }
            result.expect("both manifests fit");
            let result = pick.finish("list".into());
            if limit < total {
                let err = result.expect_err("final list exceeds remaining budget");
                assert!(
                    err.to_string()
                        .contains("Manifest output byte limit exceeded"),
                    "{err}"
                );
            } else {
                assert_eq!(result.expect("exact budget").len(), 3);
            }
        }
    }

    #[tokio::test]
    async fn replay_pick_changes_preserves_empty_metric_maps() {
        let version = FormatVersion::V2;
        let mut source_entry = entry(1, version);
        source_entry.data_file.column_sizes.clear();
        source_entry.data_file.value_counts.clear();
        source_entry.data_file.null_value_counts.clear();
        source_entry.data_file.nan_value_counts.clear();
        source_entry.data_file.lower_bounds.clear();
        source_entry.data_file.upper_bounds.clear();
        source_entry.metric_encoding.empty_column_sizes = true;
        source_entry.metric_encoding.empty_value_counts = true;
        source_entry.metric_encoding.empty_null_value_counts = true;
        source_entry.metric_encoding.empty_nan_value_counts = true;
        source_entry.metric_encoding.lower_bounds = Some(Box::new([]));
        source_entry.metric_encoding.upper_bounds = Some(Box::new([]));

        let (store, url, metadata, _) =
            rewrite_fixture(version, vec![(0, vec![source_entry])], false).await;
        let source = metadata.current_snapshot().expect("source");
        let mut pick = replay(&url, version);
        pick.pick_changes(&store, source, false)
            .await
            .expect("source");
        assert_eq!(pick.artifacts.len(), 1);
        let replayed =
            crate::spec::Manifest::parse_avro(&pick.artifacts[0].1).expect("replayed manifest");
        assert_eq!(replayed.entries.len(), 1);
        let encoding = &replayed.entries[0].metric_encoding;
        assert!(encoding.empty_column_sizes);
        assert!(encoding.empty_value_counts);
        assert!(encoding.empty_null_value_counts);
        assert!(encoding.empty_nan_value_counts);
        assert_eq!(encoding.lower_bounds.as_deref(), Some(&[][..]));
        assert_eq!(encoding.upper_bounds.as_deref(), Some(&[][..]));
    }
}
