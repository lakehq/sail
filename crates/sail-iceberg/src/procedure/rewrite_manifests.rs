// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashSet};
use std::ops::Range;
use std::sync::Arc;

use datafusion::arrow::array::{Int32Array, RecordBatch};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result, exec_err, not_impl_err, plan_err};
use futures::{StreamExt, TryStreamExt, stream};
use sail_common_datafusion::lakeprocedure::LakeProcedureInvocation;

use super::arguments::{optional_bool, optional_i32, optional_string_array};
use super::manifest::{
    MAX_ENTRIES, MAX_INPUT_BYTES, MAX_OUTPUT_BYTES, missing_counts, populate_counts, read_entries,
};
use crate::io::{DEFAULT_MANIFEST_FETCH_CONCURRENCY, ManifestReadBudget, StoreContext};
use crate::spec::manifest_list::{ManifestListWriteContext, ManifestListWriter};
use crate::spec::snapshots::{SnapshotRetention, Summary};
use crate::spec::{
    DataContentType, FormatVersion, Literal, MAIN_BRANCH, ManifestContentType, ManifestEntry,
    ManifestFile, ManifestMetadata, ManifestWriter, Operation, PartitionSpec, PrimitiveLiteral,
    SnapshotBuilder, SnapshotReference, StructType, TableMetadata, TableRequirement, TableUpdate,
};
use crate::table::files::{
    EntrySelection, ManifestScope, SnapshotScope, scan_manifests_with_budget,
};

const TARGET_SIZE_PROPERTY: &str = "commit.manifest.target-size-bytes";
const DEFAULT_TARGET_SIZE: u64 = 8 * 1024 * 1024;
// Counts encoded payloads retained across all groups and the final manifest list.
// Decoded entries, descriptors and serializer temporaries are not an RSS budget.
struct OutputBudget {
    limit: usize,
    used: usize,
}

impl OutputBudget {
    fn new(limit: usize) -> Self {
        Self { limit, used: 0 }
    }

    fn reserve(&mut self, bytes: usize) -> Result<()> {
        self.used = self
            .used
            .checked_add(bytes)
            .filter(|total| *total <= self.limit)
            .ok_or_else(|| {
                DataFusionError::Execution("Manifest output byte limit exceeded".into())
            })?;
        Ok(())
    }

    fn remaining(&self) -> usize {
        self.limit - self.used
    }
}

pub(crate) struct RewriteManifests {
    spec_id: Option<i32>,
    sort_by: Option<Vec<String>>,
}

pub(super) struct PreparedManifestRewrite {
    pub requirements: Vec<TableRequirement>,
    pub updates: Vec<TableUpdate>,
    pub manifests: Vec<(String, Vec<u8>)>,
    pub output: RecordBatch,
}

struct RewriteGroup {
    metadata: ManifestMetadata,
    sources: Vec<ManifestFile>,
    entries: Vec<(usize, usize, ManifestEntry)>,
    needs_normalization: bool,
}

struct EncodedManifest {
    descriptor: ManifestFile,
    bytes: Vec<u8>,
    range: Range<usize>,
}

impl RewriteManifests {
    pub(super) fn from_invocation(invocation: &LakeProcedureInvocation) -> Result<Self> {
        // Spark's caching option is a performance hint. This implementation materializes each
        // selected group on the coordinator for both settings, without a Spark dataset cache.
        optional_bool(invocation, "use_caching")?;
        Ok(Self {
            spec_id: optional_i32(invocation, "spec_id")?,
            sort_by: optional_string_array(invocation, "sort_by")?,
        })
    }

    fn sort_ordinals(&self, spec: &PartitionSpec) -> Result<Vec<usize>> {
        let Some(names) = &self.sort_by else {
            return Ok((0..spec.fields().len()).collect());
        };
        if names.is_empty() {
            return plan_err!("sort_by must not be empty when provided");
        }

        // SPDX-SnippetBegin
        // SPDX-License-Identifier: Apache-2.0
        // SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/spark/v4.1/spark/src/main/java/org/apache/iceberg/spark/actions/RewriteManifestsSparkAction.java#L181-L202
        let mut ordinals = Vec::new();
        let mut missing = Vec::new();
        for name in names {
            if let Some(index) = spec.fields().iter().position(|field| &field.name == name) {
                // Repeating a sort field cannot break a tie on its first occurrence.
                if !ordinals.contains(&index) {
                    ordinals.push(index);
                }
            } else {
                missing.push(name.as_str());
            }
        }
        if !missing.is_empty() {
            return plan_err!(
                "Cannot set manifest sorting because specified field(s) [{}] were not found in current partition spec. Spec ID {}",
                missing.join(", "),
                spec.spec_id()
            );
        }
        // SPDX-SnippetEnd
        Ok(ordinals)
    }

    pub(super) async fn prepare(
        &self,
        store: &StoreContext,
        table_url: &url::Url,
        metadata: &TableMetadata,
        output_schema: SchemaRef,
    ) -> Result<PreparedManifestRewrite> {
        self.prepare_with_limits(
            store,
            table_url,
            metadata,
            output_schema,
            ManifestReadBudget::new(MAX_INPUT_BYTES, MAX_ENTRIES),
            MAX_OUTPUT_BYTES,
        )
        .await
    }

    #[cfg(test)]
    async fn prepare_with_entry_limit(
        &self,
        store: &StoreContext,
        table_url: &url::Url,
        metadata: &TableMetadata,
        output_schema: SchemaRef,
        max_entries: usize,
    ) -> Result<PreparedManifestRewrite> {
        self.prepare_with_limits(
            store,
            table_url,
            metadata,
            output_schema,
            ManifestReadBudget::new(MAX_INPUT_BYTES, max_entries),
            MAX_OUTPUT_BYTES,
        )
        .await
    }

    async fn prepare_with_limits(
        &self,
        store: &StoreContext,
        table_url: &url::Url,
        metadata: &TableMetadata,
        output_schema: SchemaRef,
        input: ManifestReadBudget,
        max_output_bytes: usize,
    ) -> Result<PreparedManifestRewrite> {
        let mut budget = OutputBudget::new(max_output_bytes);
        let spec_id = self.spec_id.unwrap_or(metadata.default_spec_id);
        let spec = metadata
            .partition_specs
            .iter()
            .find(|spec| spec.spec_id() == spec_id)
            .ok_or_else(|| DataFusionError::Plan(format!("Invalid spec id {spec_id}")))?;
        let sort_ordinals = self.sort_ordinals(spec)?;
        let target_size = metadata
            .properties
            .get(TARGET_SIZE_PROPERTY)
            .map(|value| value.parse::<u64>())
            .transpose()
            .map_err(|_| {
                DataFusionError::Plan(format!("{TARGET_SIZE_PROPERTY} must be a positive integer"))
            })?
            .unwrap_or(DEFAULT_TARGET_SIZE);
        if target_size == 0 {
            return plan_err!("{TARGET_SIZE_PROPERTY} must be positive");
        }
        let mut prepared = PreparedManifestRewrite {
            requirements: vec![],
            updates: vec![],
            manifests: vec![],
            output: output(output_schema.clone(), 0, 0)?,
        };
        let Some(parent) = metadata.current_snapshot() else {
            return Ok(prepared);
        };
        if parent.key_id.is_some() || !metadata.encryption_keys.is_empty() {
            return not_impl_err!("rewrite_manifests does not support encrypted table metadata");
        }
        let mut manifests = scan_manifests_with_budget(
            store,
            metadata,
            &ManifestScope {
                snapshots: SnapshotScope::Current,
                content: None,
            },
            &input,
        )
        .await?;
        let mut selected = HashSet::new();
        for content in [ManifestContentType::Data, ManifestContentType::Deletes] {
            let matching = manifests
                .iter()
                .filter(|manifest| {
                    manifest.partition_spec_id == spec_id && manifest.content == content
                })
                .collect::<Vec<_>>();
            let size = matching.iter().try_fold(0u64, |size, manifest| {
                let length = u64::try_from(manifest.manifest_length)
                    .map_err(|_| DataFusionError::Execution("Negative manifest length".into()))?;
                size.checked_add(length)
                    .ok_or_else(|| DataFusionError::Execution("Manifest size overflow".into()))
            })?;
            if matching.len() == 1 && size <= target_size {
                continue;
            }
            selected.extend(
                matching
                    .iter()
                    .map(|manifest| manifest.manifest_path.clone()),
            );
        }
        if selected.is_empty() {
            return Ok(prepared);
        }
        let mut selected_bytes = manifests
            .iter()
            .filter(|m| selected.contains(&m.manifest_path))
            .try_fold(0u64, |size, manifest| {
                size.checked_add(manifest.manifest_length as u64)
            })
            .ok_or_else(|| DataFusionError::Execution("Manifest size overflow".into()))?;
        if selected_bytes > MAX_INPUT_BYTES {
            return not_impl_err!(
                "rewrite_manifests supports at most {MAX_INPUT_BYTES} bytes of input manifests per call"
            );
        }
        if metadata.format_version == FormatVersion::V3
            && (parent.first_row_id.is_none()
                || manifests
                    .iter()
                    .any(|m| m.content == ManifestContentType::Data && m.first_row_id.is_none()))
        {
            return not_impl_err!(
                "rewrite_manifests requires assigned row lineage after a v3 upgrade"
            );
        }
        let first_row_id = if metadata.format_version == FormatVersion::V3 {
            Some(metadata.next_row_id.filter(|id| *id >= 0).ok_or_else(|| {
                DataFusionError::Execution("Missing valid next-row-id for v3 table".into())
            })?)
        } else {
            None
        };
        let snapshot_id = crate::utils::snapshot_id::generate_snapshot_id();
        let sequence_number = if metadata.format_version == FormatVersion::V1 {
            0
        } else {
            metadata
                .last_sequence_number
                .checked_add(1)
                .ok_or_else(|| {
                    DataFusionError::Execution("Iceberg sequence number overflow".into())
                })?
        };
        let mut added = vec![];
        let mut live_entries = 0usize;
        let mut replaced = HashSet::new();
        for content in [ManifestContentType::Data, ManifestContentType::Deletes] {
            // Default compaction keeps each historical schema separate. An explicit sort
            // must cluster all matching manifests together, even across schema changes.
            let mut groups: BTreeMap<Option<String>, RewriteGroup> = BTreeMap::new();
            let matching_indices: Vec<usize> = manifests
                .iter()
                .enumerate()
                .filter_map(|(idx, m)| {
                    (m.content == content && selected.contains(&m.manifest_path)).then_some(idx)
                })
                .collect();
            let load_futures: Vec<_> = matching_indices
                .into_iter()
                .map(|idx| {
                    let descriptor = manifests[idx].clone();
                    let input = &input;
                    async move {
                        let (manifest_metadata, entries, needs_normalization) =
                            read_entries(store, &descriptor, input).await?;
                        Ok::<_, DataFusionError>((
                            idx,
                            manifest_metadata,
                            entries,
                            needs_normalization,
                        ))
                    }
                })
                .collect();
            let loaded_manifests: Vec<(usize, ManifestMetadata, Vec<ManifestEntry>, bool)> =
                stream::iter(load_futures)
                    .buffered(DEFAULT_MANIFEST_FETCH_CONCURRENCY)
                    .try_collect()
                    .await?;
            for (idx, mut manifest_metadata, entries, mut needs_normalization) in loaded_manifests {
                let descriptor = &mut manifests[idx];
                needs_normalization |= manifest_metadata.format_version != metadata.format_version;
                if metadata.format_version != FormatVersion::V1 && missing_counts(descriptor) {
                    needs_normalization = true;
                    populate_counts(descriptor, &entries)?;
                }
                if manifest_metadata.partition_spec != *spec || manifest_metadata.content != content
                {
                    return exec_err!(
                        "Manifest header does not match its descriptor: {}",
                        descriptor.manifest_path
                    );
                }
                manifest_metadata.format_version = metadata.format_version;
                // The standalone schema-id header is optional in legacy manifests.
                manifest_metadata.schema_id = manifest_metadata.schema.schema_id();
                let key = self
                    .sort_by
                    .is_none()
                    .then(|| serde_json::to_string(&manifest_metadata.schema))
                    .transpose()
                    .map_err(|error| DataFusionError::External(Box::new(error)))?;
                let group = groups.entry(key).or_insert_with(|| RewriteGroup {
                    metadata: manifest_metadata.clone(),
                    sources: vec![],
                    entries: vec![],
                    needs_normalization: false,
                });
                // Bind promoted partition values to the newest schema used by this spec.
                // read_entries preserves original bound bytes, including dropped fields.
                if manifest_metadata.schema_id > group.metadata.schema_id {
                    group.metadata = manifest_metadata;
                }
                group.needs_normalization |= needs_normalization;
                let source = group.sources.len();
                group.sources.push(descriptor.clone());
                for (ordinal, entry) in entries
                    .into_iter()
                    .enumerate()
                    .filter(|(_, entry)| EntrySelection::live().matches(entry))
                {
                    let is_data = entry.data_file.content == DataContentType::Data;
                    if is_data != (content == ManifestContentType::Data) {
                        return exec_err!("Manifest contains a file with incompatible content");
                    }
                    if first_row_id.is_some() && is_data && entry.data_file.first_row_id.is_none() {
                        return not_impl_err!(
                            "rewrite_manifests requires assigned data-file row lineage"
                        );
                    }
                    group.entries.push((source, ordinal, entry));
                }
            }
            for (_, group) in groups {
                if group.sources.len() == 1
                    && group.sources[0].manifest_length as u64 <= target_size
                {
                    continue;
                }
                let partition_type = spec
                    .partition_type(&group.metadata.schema)
                    .map_err(DataFusionError::Execution)?;
                let mut keyed = group
                    .entries
                    .into_iter()
                    .map(|(source, ordinal, entry)| {
                        let key = partition_key(&entry, &sort_ordinals, &partition_type)?;
                        Ok((key, (source, ordinal), entry))
                    })
                    .collect::<Result<Vec<_>>>()?;
                keyed.sort_by(|left, right| left.0.cmp(&right.0));
                // Plan the initial ranges from the source manifest sizes, as Iceberg does.
                // Compression of the rewritten entries can otherwise collapse all ranges.
                let source_bytes: u64 = group
                    .sources
                    .iter()
                    .map(|source| source.manifest_length as u64)
                    .sum();
                let target_count = source_bytes
                    .div_ceil(target_size)
                    .clamp(1, keyed.len().max(1) as u64)
                    as usize;
                let ranges = manifest_ranges(keyed.len(), target_count, |index| {
                    self.sort_by.is_some() && keyed[index - 1].0 == keyed[index].0
                });
                let (origins, entries): (Vec<_>, Vec<_>) = keyed
                    .into_iter()
                    .map(|(_, origin, entry)| (origin, entry))
                    .unzip();
                let retained_before_group = budget.used;
                let candidates = encode_manifests_with_budget(
                    &group.metadata,
                    &entries,
                    target_size,
                    sequence_number,
                    snapshot_id,
                    ranges,
                    &mut budget,
                )?;
                // Avoid rewriting identical groups, including indivisible oversized entries.
                // Equal manifest counts alone do not establish that clustering is unchanged.
                if !group.needs_normalization
                    && same_source_groups(&candidates, &origins, group.sources.len())
                {
                    // Discarded candidates do not consume the later groups' budget.
                    budget.used = retained_before_group;
                    continue;
                }
                replaced.extend(group.sources.into_iter().map(|source| source.manifest_path));
                live_entries += entries.len();
                for EncodedManifest {
                    mut descriptor,
                    bytes,
                    ..
                } in candidates
                {
                    let filename = format!("optimized-m-{}.avro", uuid::Uuid::new_v4());
                    let (path, manifest_uri) =
                        crate::physical_plan::write_location::resolve_same_store_metadata_artifact(
                            &metadata.properties,
                            table_url,
                            &filename,
                        )?;
                    descriptor.manifest_path = manifest_uri;
                    if content == ManifestContentType::Data {
                        // All existing entries have explicit row IDs, so no ID space is allocated.
                        descriptor.first_row_id = first_row_id;
                    }
                    prepared.manifests.push((path, bytes));
                    added.push(descriptor);
                }
            }
        }
        if replaced.is_empty() {
            return Ok(prepared);
        }
        // V1 lists may omit counts even after a table upgrade. A new V2+ list requires
        // actual counts for retained manifests, including those outside the selected spec.
        if metadata.format_version != FormatVersion::V1 {
            let mut missing_indices = Vec::new();
            for (idx, descriptor) in manifests.iter().enumerate() {
                if replaced.contains(&descriptor.manifest_path) || !missing_counts(descriptor) {
                    continue;
                }
                let length = u64::try_from(descriptor.manifest_length)
                    .map_err(|_| DataFusionError::Execution("Negative manifest length".into()))?;
                selected_bytes = selected_bytes
                    .checked_add(length)
                    .ok_or_else(|| DataFusionError::Execution("Manifest size overflow".into()))?;
                if selected_bytes > MAX_INPUT_BYTES {
                    return not_impl_err!(
                        "rewrite_manifests supports at most {MAX_INPUT_BYTES} bytes of input manifests per call"
                    );
                }
                missing_indices.push(idx);
            }
            let count_futures: Vec<_> = missing_indices
                .into_iter()
                .map(|idx| {
                    let descriptor = manifests[idx].clone();
                    let input = &input;
                    async move {
                        let (_, entries, _) = read_entries(store, &descriptor, input).await?;
                        Ok::<_, DataFusionError>((idx, entries))
                    }
                })
                .collect();
            let counted: Vec<(usize, Vec<ManifestEntry>)> = stream::iter(count_futures)
                .buffered(DEFAULT_MANIFEST_FETCH_CONCURRENCY)
                .try_collect()
                .await?;
            for (idx, entries) in counted {
                populate_counts(&mut manifests[idx], &entries)?;
            }
        }
        let added_count = added.len();
        let mut list = ManifestListWriter::new();
        for manifest in added.into_iter().chain(
            manifests
                .into_iter()
                .filter(|m| !replaced.contains(&m.manifest_path)),
        ) {
            list.append(manifest);
        }
        let list_filename = format!("snap-{snapshot_id}-{}.avro", uuid::Uuid::new_v4());
        let (list_path, manifest_list_uri) =
            crate::physical_plan::write_location::resolve_same_store_metadata_artifact(
                &metadata.properties,
                table_url,
                &list_filename,
            )?;
        let list_bytes = list
            .to_bytes_with_context_and_limit(
                ManifestListWriteContext {
                    version: metadata.format_version,
                    snapshot_id,
                    parent_snapshot_id: Some(parent.snapshot_id()),
                    sequence_number,
                    first_row_id,
                },
                budget.remaining(),
            )
            .map_err(DataFusionError::Execution)?;
        budget.reserve(list_bytes.len())?;
        let mut summary = Summary::new(Operation::Replace);
        for (key, value) in &parent.summary().additional_properties {
            if key.starts_with("total-") {
                summary = summary.with_property(key, value);
            }
        }
        summary = summary
            .with_property("manifests-replaced", replaced.len().to_string())
            .with_property("manifests-created", added_count.to_string())
            .with_property("entries-processed", live_entries.to_string());
        let mut snapshot = SnapshotBuilder::new()
            .with_snapshot_id(snapshot_id)
            .with_parent_snapshot_id(parent.snapshot_id())
            .with_sequence_number(sequence_number)
            .with_schema_id(metadata.current_schema_id)
            .with_manifest_list(manifest_list_uri)
            .with_summary(summary);
        if let Some(first_row_id) = first_row_id {
            snapshot = snapshot.with_first_row_id(first_row_id).with_added_rows(0);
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
        prepared.requirements = vec![
            TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_string(),
                snapshot_id: Some(parent.snapshot_id()),
            },
            TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: metadata.current_schema_id,
            },
            TableRequirement::DefaultSpecIdMatch {
                default_spec_id: metadata.default_spec_id,
            },
        ];
        prepared.updates = vec![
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
        prepared.manifests.push((list_path, list_bytes));
        prepared.output = output(output_schema, replaced.len(), added_count)?;
        Ok(prepared)
    }
}

fn output(schema: SchemaRef, rewritten: usize, added: usize) -> Result<RecordBatch> {
    let count = |value| {
        i32::try_from(value)
            .map_err(|_| DataFusionError::Execution("Manifest count exceeds int32".into()))
    };
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![count(rewritten)?])),
            Arc::new(Int32Array::from(vec![count(added)?])),
        ],
    )?)
}

fn partition_key(
    entry: &ManifestEntry,
    ordinals: &[usize],
    partition_type: &StructType,
) -> Result<Vec<Option<PrimitiveLiteral>>> {
    ordinals
        .iter()
        .map(|&index| match entry.data_file.partition.get(index) {
            Some(None) => Ok(None),
            Some(Some(Literal::Primitive(value))) => partition_type.fields()[index]
                .field_type
                .as_primitive_type()
                .and_then(|ty| ty.promote_literal(value))
                .map(|value| Some(value.into_owned()))
                .ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "Incompatible Iceberg partition value at index {index}"
                    ))
                }),
            Some(_) => exec_err!("Iceberg partition values must be primitive"),
            None => exec_err!("Missing Iceberg partition value at index {index}"),
        })
        .collect()
}

fn same_source_groups(
    candidates: &[EncodedManifest],
    origins: &[(usize, usize)],
    source_count: usize,
) -> bool {
    candidates.len() == source_count
        && candidates.iter().enumerate().all(|(source, candidate)| {
            origins[candidate.range.clone()]
                .iter()
                .enumerate()
                .all(|(ordinal, origin)| *origin == (source, ordinal))
        })
}

fn manifest_ranges(
    len: usize,
    target_count: usize,
    splits_key: impl Fn(usize) -> bool,
) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut start = 0;
    for i in 1..=target_count {
        if start == len {
            break;
        }
        let boundary = i * (len / target_count) + i.min(len % target_count);
        let mut end = boundary.max(start + 1);
        // Keep equal sort keys together unless the encoded manifest exceeds the size target.
        while end < len && splits_key(end) {
            end += 1;
        }
        ranges.push(start..end);
        start = end;
    }
    ranges
}

#[cfg(test)]
fn encode_manifests(
    metadata: &ManifestMetadata,
    entries: &[ManifestEntry],
    target_size: u64,
    sequence_number: i64,
    snapshot_id: i64,
) -> Result<Vec<EncodedManifest>> {
    encode_manifests_with_budget(
        metadata,
        entries,
        target_size,
        sequence_number,
        snapshot_id,
        std::iter::once(0..entries.len()).collect(),
        &mut OutputBudget::new(MAX_OUTPUT_BYTES),
    )
}

/// Split contiguous partition-clustered ranges using actual encoded size, including headers.
/// A single entry is indivisible and may exceed the target, as with a rolling writer.
fn encode_manifests_with_budget(
    metadata: &ManifestMetadata,
    entries: &[ManifestEntry],
    target_size: u64,
    sequence_number: i64,
    snapshot_id: i64,
    mut pending: Vec<Range<usize>>,
    budget: &mut OutputBudget,
) -> Result<Vec<EncodedManifest>> {
    pending.reverse();
    let mut output = vec![];
    while let Some(range) = pending.pop() {
        let chunk = &entries[range.clone()];
        if chunk.is_empty() {
            continue;
        }
        let mut writer = ManifestWriter::new(Some(snapshot_id), None, metadata.clone());
        for entry in chunk {
            writer
                .add_existing_entry(entry.clone())
                .map_err(DataFusionError::Execution)?;
        }
        // Trials are dropped before splitting. Bound each encoding independently;
        // only completed candidates reserve cumulative retained output bytes.
        let bytes = writer
            .to_avro_bytes_with_limit(budget.remaining())
            .map_err(DataFusionError::Execution)?;
        if bytes.len() as u64 > target_size && chunk.len() > 1 {
            let split = range.start + chunk.len() / 2;
            pending.push(split..range.end);
            pending.push(range.start..split);
            continue;
        }
        let mut descriptor = writer
            .into_manifest_file(String::new(), sequence_number, snapshot_id)
            .map_err(DataFusionError::Execution)?;
        descriptor.manifest_length = i64::try_from(bytes.len())
            .map_err(|_| DataFusionError::Execution("Manifest length exceeds int64".into()))?;
        budget.reserve(bytes.len())?;
        output.push(EncodedManifest {
            descriptor,
            bytes,
            range,
        });
    }
    Ok(output)
}

#[cfg(test)]
#[expect(clippy::expect_used)]
pub(crate) mod tests {
    use object_store::ObjectStoreExt;

    use super::*;
    use crate::spec::{DataFile, Datum, Manifest, ManifestStatus, PrimitiveType, Schema};

    pub(crate) fn entry(index: i64, version: FormatVersion) -> ManifestEntry {
        let file: DataFile = serde_json::from_value(serde_json::json!({
            "content": "DATA", "file_path": format!("data/{index}.parquet"),
            "file_format": "PARQUET", "partition": [], "record_count": 2,
            "file_size_in_bytes": 100, "partition_spec_id": 0,
            "block_size_in_bytes": (version == FormatVersion::V1).then_some(67_108_864),
            "first_row_id": (version == FormatVersion::V3).then_some(index * 2)
        }))
        .expect("file");
        ManifestEntry::new(
            ManifestStatus::Added,
            Some(index + 10),
            Some(index),
            Some(index),
            file,
        )
    }

    pub(crate) async fn rewrite_fixture(
        version: FormatVersion,
        inputs: Vec<(i32, Vec<ManifestEntry>)>,
        unknown_counts: bool,
    ) -> (StoreContext, url::Url, TableMetadata, Vec<ManifestFile>) {
        use object_store::memory::InMemory;
        use object_store::path::Path;

        let url = url::Url::parse("memory://bucket/table/").expect("URL");
        let store = StoreContext::new(Arc::new(InMemory::new()), &url).expect("store");
        let schema = Schema::builder().build().expect("schema");
        let mut specs = vec![PartitionSpec::unpartitioned_spec()];
        let mut descriptors = vec![];
        let mut list = ManifestListWriter::new();
        for (index, (spec_id, entries)) in inputs.into_iter().enumerate() {
            let spec: PartitionSpec = serde_json::from_value(serde_json::json!({
                "spec-id": spec_id, "fields": []
            }))
            .expect("spec");
            if !specs.contains(&spec) {
                specs.push(spec.clone());
            }
            let mut writer = ManifestWriter::new(
                Some(10),
                None,
                ManifestMetadata::new(
                    Arc::new(schema.clone()),
                    0,
                    spec,
                    version,
                    ManifestContentType::Data,
                ),
            );
            for mut entry in entries {
                entry.data_file.partition_spec_id = spec_id;
                writer.add_entry(entry);
            }
            let bytes = writer.to_avro_bytes_v2().expect("manifest");
            let path = format!("metadata/input-{index}.avro");
            let mut descriptor = writer
                .into_manifest_file(path.clone(), 0, 10)
                .expect("descriptor");
            descriptor.manifest_length = bytes.len() as i64;
            if version == FormatVersion::V1 {
                descriptor.min_sequence_number = 0;
            }
            if unknown_counts {
                descriptor.added_files_count = None;
                descriptor.existing_files_count = None;
                descriptor.deleted_files_count = None;
                descriptor.added_rows_count = None;
                descriptor.existing_rows_count = None;
                descriptor.deleted_rows_count = None;
            }
            store
                .prefixed
                .put(&Path::from(path), bytes.into())
                .await
                .expect("write");
            list.append(descriptor.clone());
            descriptors.push(descriptor);
        }
        let list_bytes = list
            .to_bytes_with_context(ManifestListWriteContext {
                version,
                snapshot_id: 10,
                parent_snapshot_id: None,
                sequence_number: 0,
                first_row_id: None,
            })
            .expect("list");
        store
            .prefixed
            .put(&Path::from("metadata/list.avro"), list_bytes.into())
            .await
            .expect("write list");
        let metadata = serde_json::from_value(serde_json::json!({
            "format-version": version,
            "location": url.as_str(),
            "last-updated-ms": 0,
            "last-column-id": 0,
            "schemas": [schema],
            "current-schema-id": 0,
            "partition-specs": specs,
            "current-snapshot-id": 10,
            "snapshots": [{
                "snapshot-id": 10, "sequence-number": 0, "timestamp-ms": 0,
                "manifest-list": "metadata/list.avro", "summary": {"operation": "append"}
            }]
        }))
        .expect("table metadata");
        (store, url, metadata, descriptors)
    }

    pub(crate) fn operation() -> RewriteManifests {
        RewriteManifests {
            spec_id: None,
            sort_by: None,
        }
    }

    pub(crate) fn output_schema() -> SchemaRef {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        Arc::new(Schema::new(vec![
            Field::new("rewritten_manifests_count", DataType::Int32, false),
            Field::new("added_manifests_count", DataType::Int32, false),
        ]))
    }

    #[tokio::test]
    async fn optional_v1_counts_survive_rewrite_and_upgrade() {
        use futures::TryStreamExt;

        use crate::spec::ManifestList;

        let retained_entries = [
            ManifestStatus::Added,
            ManifestStatus::Existing,
            ManifestStatus::Deleted,
        ]
        .into_iter()
        .enumerate()
        .map(|(index, status)| {
            let mut entry = entry(index as i64 + 3, FormatVersion::V1);
            entry.status = status;
            entry
        })
        .collect::<Vec<_>>();
        for upgraded in [false, true] {
            let (store, url, mut metadata, descriptors) = rewrite_fixture(
                FormatVersion::V1,
                vec![
                    (0, vec![entry(1, FormatVersion::V1)]),
                    (0, vec![entry(2, FormatVersion::V1)]),
                    (1, retained_entries.clone()),
                ],
                true,
            )
            .await;
            if upgraded {
                metadata.format_version = FormatVersion::V2;
                let before = store
                    .prefixed
                    .list(None)
                    .try_collect::<Vec<_>>()
                    .await
                    .expect("objects");
                let error = operation()
                    .prepare_with_entry_limit(&store, &url, &metadata, output_schema(), 7)
                    .await
                    .err()
                    .expect("retained entries share budget");
                assert!(error.to_string().contains("Manifest entry limit exceeded"));
                assert_eq!(
                    store
                        .prefixed
                        .list(None)
                        .try_collect::<Vec<_>>()
                        .await
                        .expect("objects"),
                    before
                );
            }
            let counting = Arc::new(crate::io::test_store::TestStore::new(store.base.clone()));
            let store = StoreContext::new(counting.clone(), &url).expect("counting store");
            let prepared = operation()
                .prepare_with_entry_limit(
                    &store,
                    &url,
                    &metadata,
                    output_schema(),
                    if upgraded { 8 } else { 5 },
                )
                .await
                .expect("prepare");
            let gets = counting.gets.lock().expect("get counts");
            assert_eq!(gets.len(), if upgraded { 4 } else { 3 });
            assert!(gets.values().all(|count| *count == 1), "{gets:?}");
            drop(gets);
            assert_eq!(
                prepared
                    .output
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("count")
                    .value(0),
                2
            );
            assert_eq!(
                prepared
                    .output
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("count")
                    .value(0),
                1
            );
            let (_, list) = prepared.manifests.last().expect("list");
            let list =
                ManifestList::parse_with_version(list, metadata.format_version).expect("list");
            assert_eq!(list.entries().len(), 2);
            let retained = list
                .entries()
                .iter()
                .find(|m| m.manifest_path == descriptors[2].manifest_path)
                .expect("retained");
            if upgraded {
                assert_eq!(retained.added_files_count, Some(1));
                assert_eq!(retained.added_rows_count, Some(2));
                assert_eq!(retained.existing_files_count, Some(1));
                assert_eq!(retained.deleted_rows_count, Some(2));
                let mut expected = descriptors[2].clone();
                expected.added_files_count = Some(1);
                expected.existing_files_count = Some(1);
                expected.deleted_files_count = Some(1);
                expected.added_rows_count = Some(2);
                expected.existing_rows_count = Some(2);
                expected.deleted_rows_count = Some(2);
                assert_eq!(retained, &expected);
            } else {
                assert_eq!(retained, &descriptors[2]);
            }
        }
        let (store, url, metadata, _) = rewrite_fixture(
            FormatVersion::V1,
            vec![(0, vec![entry(1, FormatVersion::V1)])],
            true,
        )
        .await;
        let prepared = operation()
            .prepare(&store, &url, &metadata, output_schema())
            .await
            .expect("no-op");
        assert!(prepared.updates.is_empty());
        assert!(prepared.requirements.is_empty());
        assert!(prepared.manifests.is_empty());
    }

    #[tokio::test]
    async fn inline_v1_rewrite_charges_discovery_even_for_a_noop() {
        let version = FormatVersion::V1;
        let (store, url, mut metadata, manifests) =
            rewrite_fixture(version, vec![(0, vec![entry(1, version)])], false).await;
        let descriptor = &manifests[0];
        let size = descriptor.manifest_length as u64;
        metadata.snapshots[0].manifest_list.clear();
        metadata.snapshots[0].manifests = Some(vec![descriptor.manifest_path.clone()]);

        // With one small manifest, discovery alone reads one path and one record.
        // Forcing a rewrite must charge the read of that same file a second time.
        for rewrite in [false, true] {
            let (bytes, records) = if rewrite {
                metadata
                    .properties
                    .insert(TARGET_SIZE_PROPERTY.into(), "1".into());
                (2 * size, 3)
            } else {
                (size, 2)
            };
            for (byte_limit, entry_limit, error) in [
                (
                    bytes - 1,
                    records,
                    Some("Manifest input byte limit exceeded"),
                ),
                (bytes, records - 1, Some("Manifest entry limit exceeded")),
                (bytes, records, None),
            ] {
                let result = operation()
                    .prepare_with_limits(
                        &store,
                        &url,
                        &metadata,
                        output_schema(),
                        ManifestReadBudget::new(byte_limit, entry_limit),
                        MAX_OUTPUT_BYTES,
                    )
                    .await;
                if let Some(error) = error {
                    let err = result.err().expect("input budget must be enforced");
                    assert!(err.to_string().contains(error), "{err}");
                } else {
                    assert_eq!(!result.expect("exact budget").updates.is_empty(), rewrite);
                }
            }
        }
    }

    #[tokio::test]
    async fn entry_budget_counts_deleted_records_across_manifests_before_staging() {
        use futures::TryStreamExt;

        for statuses in [
            [
                ManifestStatus::Added,
                ManifestStatus::Existing,
                ManifestStatus::Added,
            ],
            [ManifestStatus::Deleted; 3],
            [
                ManifestStatus::Deleted,
                ManifestStatus::Added,
                ManifestStatus::Existing,
            ],
        ] {
            let entries = statuses
                .into_iter()
                .enumerate()
                .map(|(index, status)| {
                    let mut entry = entry(index as i64, FormatVersion::V2);
                    entry.status = status;
                    entry
                })
                .collect::<Vec<_>>();
            // Both a single oversized manifest and a cumulative cross-manifest limit.
            for inputs in [
                vec![(0, entries.clone())],
                vec![(0, entries[..2].to_vec()), (0, entries[2..].to_vec())],
            ] {
                let (store, url, mut metadata, descriptors) =
                    rewrite_fixture(FormatVersion::V2, inputs, false).await;
                metadata
                    .properties
                    .insert(TARGET_SIZE_PROPERTY.into(), "1".into());
                let before = store
                    .prefixed
                    .list(None)
                    .try_collect::<Vec<_>>()
                    .await
                    .expect("objects");
                let metadata_before = serde_json::to_value(&metadata).expect("metadata");
                let records = descriptors.len() + entries.len();
                for limit in [0, records - 1, records] {
                    let result = operation()
                        .prepare_with_entry_limit(&store, &url, &metadata, output_schema(), limit)
                        .await;
                    if limit < records {
                        let error = result.err().expect("entry limit");
                        assert!(
                            error.to_string().contains("Manifest entry limit exceeded"),
                            "{error}"
                        );
                    } else {
                        let prepared = result.expect("exact budget");
                        assert!(!prepared.updates.is_empty());
                        let snapshot = prepared
                            .updates
                            .iter()
                            .find_map(|update| match update {
                                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                                _ => None,
                            })
                            .expect("snapshot");
                        let live = statuses
                            .iter()
                            .filter(|status| **status != ManifestStatus::Deleted)
                            .count();
                        assert_eq!(
                            snapshot.summary().additional_properties["entries-processed"],
                            live.to_string()
                        );
                    }
                    assert_eq!(
                        store
                            .prefixed
                            .list(None)
                            .try_collect::<Vec<_>>()
                            .await
                            .expect("objects"),
                        before
                    );
                    assert_eq!(
                        serde_json::to_value(&metadata).expect("metadata"),
                        metadata_before
                    );
                }
            }
        }
    }

    #[test]
    fn output_budget_checks_overflow_without_changing_reservations() {
        let mut budget = OutputBudget::new(usize::MAX);
        budget.reserve(usize::MAX).expect("exact");
        assert!(budget.reserve(1).is_err());
        assert_eq!(budget.used, usize::MAX);
        assert_eq!(budget.remaining(), 0);
        let mut budget = OutputBudget::new(0);
        budget.reserve(0).expect("empty");
        assert!(budget.reserve(1).is_err());
        assert_eq!(budget.used, 0);
    }

    #[test]
    fn encoded_output_budget_covers_singletons_and_all_content_and_schema_groups() {
        let mut budget = OutputBudget::new(MAX_OUTPUT_BYTES);
        let mut total = 0;
        for schema_id in [0, 1] {
            for content in [ManifestContentType::Data, ManifestContentType::Deletes] {
                let metadata = ManifestMetadata::new(
                    Arc::new(
                        Schema::builder()
                            .with_schema_id(schema_id)
                            .build()
                            .expect("schema"),
                    ),
                    schema_id,
                    PartitionSpec::unpartitioned_spec(),
                    FormatVersion::V2,
                    content.clone(),
                );
                let mut item = entry(1, FormatVersion::V2);
                if content == ManifestContentType::Deletes {
                    item.data_file.content = DataContentType::PositionDeletes;
                }
                let entries = [item];
                let ranges = || std::iter::once(0..entries.len()).collect();
                let size = encode_manifests(&metadata, &entries, 1, 1, 20).expect("measure")[0]
                    .bytes
                    .len();
                for limit in [0, size - 1, size] {
                    let result = encode_manifests_with_budget(
                        &metadata,
                        &entries,
                        1,
                        1,
                        20,
                        ranges(),
                        &mut OutputBudget::new(limit),
                    );
                    assert_eq!(
                        result.is_ok(),
                        limit == size,
                        "limit={limit}, error={:?}",
                        result.err()
                    );
                }
                // Each group fits individually, but none may reset the shared budget.
                budget.limit = total + size - 1;
                assert!(
                    encode_manifests_with_budget(
                        &metadata,
                        &entries,
                        1,
                        1,
                        20,
                        ranges(),
                        &mut budget
                    )
                    .is_err()
                );
                assert_eq!(budget.used, total);
                budget.limit += 1;
                let output = encode_manifests_with_budget(
                    &metadata,
                    &entries,
                    1,
                    1,
                    20,
                    ranges(),
                    &mut budget,
                )
                .expect("exact cumulative budget");
                total += output[0].bytes.len();
                assert_eq!(budget.used, total);
            }
        }
    }

    #[tokio::test]
    async fn output_budget_rejects_before_staging_including_retained_list_descriptors() {
        use std::sync::atomic::Ordering;

        use futures::TryStreamExt;

        let (store, url, mut metadata, _) = rewrite_fixture(
            FormatVersion::V2,
            vec![
                (
                    0,
                    vec![entry(1, FormatVersion::V2), entry(2, FormatVersion::V2)],
                ),
                (1, vec![entry(3, FormatVersion::V2)]),
            ],
            false,
        )
        .await;
        metadata
            .properties
            .insert(TARGET_SIZE_PROPERTY.into(), "1".into());
        let counting = Arc::new(crate::io::test_store::TestStore::new(store.base.clone()));
        let store = StoreContext::new(counting.clone(), &url).expect("store");
        let before = store
            .prefixed
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .expect("inventory");
        let original_metadata = serde_json::to_value(&metadata).expect("metadata");
        let prepared = operation()
            .prepare(&store, &url, &metadata, output_schema())
            .await
            .expect("target 1");
        assert_eq!(prepared.manifests.len(), 3);
        let manifests_size: usize = prepared.manifests[..2].iter().map(|(_, b)| b.len()).sum();
        let list = crate::spec::ManifestList::parse_with_version(
            &prepared.manifests[2].1,
            FormatVersion::V2,
        )
        .expect("list");
        assert_eq!(list.entries().len(), 3, "includes out-of-spec descriptor");
        for limit in [0, 1, manifests_size, manifests_size + 1] {
            let error = operation()
                .prepare_with_limits(
                    &store,
                    &url,
                    &metadata,
                    output_schema(),
                    ManifestReadBudget::new(MAX_INPUT_BYTES, MAX_ENTRIES),
                    limit,
                )
                .await
                .err()
                .expect("output limit");
            assert!(
                error
                    .to_string()
                    .contains("Manifest output byte limit exceeded"),
                "{error}"
            );
            assert_eq!(counting.puts.load(Ordering::SeqCst), 0);
            assert_eq!(
                store
                    .prefixed
                    .list(None)
                    .try_collect::<Vec<_>>()
                    .await
                    .expect("inventory"),
                before
            );
            assert_eq!(
                serde_json::to_value(&metadata).expect("metadata"),
                original_metadata
            );
        }
    }

    #[tokio::test]
    async fn discarded_noop_schema_group_releases_output_budget() {
        use object_store::path::Path;

        let (store, url, mut table, _) = rewrite_fixture(FormatVersion::V2, vec![], false).await;
        let mut list = ManifestListWriter::new();
        let mut discarded_bytes = 0;
        for schema_id in [0, 1] {
            let schema = Schema::builder()
                .with_schema_id(schema_id)
                .build()
                .expect("schema");
            if schema_id == 1 {
                table.schemas.push(schema.clone());
            }
            for index in 0..2 {
                let mut writer = ManifestWriter::new(
                    Some(20),
                    None,
                    ManifestMetadata::new(
                        Arc::new(schema.clone()),
                        schema_id,
                        PartitionSpec::unpartitioned_spec(),
                        FormatVersion::V2,
                        ManifestContentType::Data,
                    ),
                );
                let mut item = entry(i64::from(schema_id * 2 + index), FormatVersion::V2);
                if schema_id == 0 {
                    item.status = ManifestStatus::Existing;
                }
                writer.add_entry(item);
                let bytes = writer.to_avro_bytes_v2().expect("source");
                if schema_id == 0 {
                    discarded_bytes += bytes.len();
                }
                let path = format!("metadata/source-{schema_id}-{index}.avro");
                let mut descriptor = writer
                    .into_manifest_file(path.clone(), 1, 20)
                    .expect("descriptor");
                descriptor.manifest_length = bytes.len() as i64;
                store
                    .prefixed
                    .put(&Path::from(path), bytes.into())
                    .await
                    .expect("source");
                list.append(descriptor);
            }
        }
        store
            .prefixed
            .put(
                &Path::from("metadata/list.avro"),
                list.to_bytes_with_context(ManifestListWriteContext {
                    version: FormatVersion::V2,
                    snapshot_id: 10,
                    parent_snapshot_id: None,
                    sequence_number: 1,
                    first_row_id: None,
                })
                .expect("list")
                .into(),
            )
            .await
            .expect("source list");
        table
            .properties
            .insert(TARGET_SIZE_PROPERTY.into(), "1".into());
        let measured = operation()
            .prepare(&store, &url, &table, output_schema())
            .await
            .expect("measure");
        let total: usize = measured.manifests.iter().map(|(_, b)| b.len()).sum();
        // Snapshot IDs can vary slightly in encoded decimal length; reserve a small margin.
        let limit = total + 64;
        assert!(discarded_bytes < limit);
        assert!(discarded_bytes > 64);
        let prepared = operation()
            .prepare_with_limits(
                &store,
                &url,
                &table,
                output_schema(),
                ManifestReadBudget::new(MAX_INPUT_BYTES, MAX_ENTRIES),
                limit,
            )
            .await
            .expect("released no-op budget");
        assert_eq!(
            prepared.output,
            output(output_schema(), 2, 2).expect("output")
        );
        for (path, bytes) in &prepared.manifests {
            store
                .prefixed
                .put(&Path::from(path.as_str()), bytes.clone().into())
                .await
                .expect("stage");
        }
        crate::operations::metadata_commit::apply_snapshot_updates(
            &url,
            &mut table,
            &prepared.updates,
            crate::operations::metadata_commit::PreviousMetadataFile::ObjectPath(
                "metadata/v1.metadata.json",
            ),
        )
        .expect("apply");
        let repeated = operation()
            .prepare(&store, &url, &table, output_schema())
            .await
            .expect("repeat noop");
        assert!(repeated.manifests.is_empty());
        assert!(repeated.updates.is_empty());
        assert_eq!(
            repeated.output,
            output(output_schema(), 0, 0).expect("output")
        );
    }

    #[test]
    fn equal_counts_only_skip_identical_source_groups_and_entry_order() {
        let metadata = ManifestMetadata::new(
            Arc::new(Schema::builder().build().expect("schema")),
            0,
            PartitionSpec::unpartitioned_spec(),
            FormatVersion::V2,
            ManifestContentType::Data,
        );
        let entries = (0..4)
            .map(|i| entry(i, FormatVersion::V2))
            .collect::<Vec<_>>();
        let target = encode_manifests(&metadata, &entries[..2], u64::MAX, 1, 20).expect("encode")[0]
            .bytes
            .len() as u64;
        let chunks = encode_manifests(&metadata, &entries, target, 1, 20).expect("chunks");
        assert_eq!(chunks.len(), 2);
        assert!(same_source_groups(
            &chunks,
            &[(0, 0), (0, 1), (1, 0), (1, 1)],
            2
        ));
        assert!(!same_source_groups(
            &chunks,
            &[(0, 0), (1, 0), (1, 1), (0, 1)],
            2
        ));
        assert!(!same_source_groups(
            &chunks,
            &[(0, 1), (0, 0), (1, 0), (1, 1)],
            2
        ));
    }

    #[tokio::test]
    async fn normalized_equal_count_groups_are_reclustered_before_becoming_stable() {
        use object_store::path::Path;

        use crate::spec::{NestedField, Transform, Type};

        let (store, url, mut table, _) = rewrite_fixture(FormatVersion::V2, vec![], false).await;
        let schema = Schema::builder()
            .with_fields([Arc::new(NestedField::optional(
                1,
                "p",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .expect("schema");
        let spec = PartitionSpec::builder()
            .add_field(1, "p", Transform::Identity)
            .build();
        table.schemas = vec![schema.clone()];
        table.partition_specs = vec![spec.clone()];
        let header = ManifestMetadata::new(
            Arc::new(schema),
            0,
            spec,
            FormatVersion::V2,
            ManifestContentType::Data,
        );
        let entries = (1..=4)
            .map(|i| {
                let mut entry = entry(i, FormatVersion::V2);
                entry.status = ManifestStatus::Existing;
                entry.data_file.partition =
                    vec![Some(Literal::Primitive(PrimitiveLiteral::Long(i)))];
                entry
            })
            .collect::<Vec<_>>();
        // Measure the exact normalized candidate pairs, not their ADDED source encoding.
        let target = [&entries[..2], &entries[2..]]
            .into_iter()
            .map(|entries| {
                encode_manifests(&header, entries, u64::MAX, 1, 10).expect("pair")[0]
                    .bytes
                    .len() as u64
            })
            .max()
            .expect("target");
        let mut list = ManifestListWriter::new();
        for (index, group) in [[0, 3], [1, 2]].into_iter().enumerate() {
            let entries = group.map(|index| entries[index].clone());
            let EncodedManifest {
                mut descriptor,
                bytes,
                ..
            } = encode_manifests(&header, &entries, u64::MAX, 1, 10)
                .expect("source")
                .remove(0);
            descriptor.manifest_path = format!("metadata/source-{index}.avro");
            store
                .prefixed
                .put(&Path::from(descriptor.manifest_path.as_str()), bytes.into())
                .await
                .expect("source");
            list.append(descriptor);
        }
        store
            .prefixed
            .put(
                &Path::from("metadata/list.avro"),
                list.to_bytes_with_context(ManifestListWriteContext {
                    version: FormatVersion::V2,
                    snapshot_id: 10,
                    parent_snapshot_id: None,
                    sequence_number: 1,
                    first_row_id: None,
                })
                .expect("list")
                .into(),
            )
            .await
            .expect("write list");
        table
            .properties
            .insert(TARGET_SIZE_PROPERTY.into(), target.to_string());
        let prepared = operation()
            .prepare(&store, &url, &table, output_schema())
            .await
            .expect("regroup");
        assert_eq!(
            prepared.output,
            output(output_schema(), 2, 2).expect("output")
        );
        for (path, bytes) in &prepared.manifests {
            store
                .prefixed
                .put(&Path::from(path.as_str()), bytes.clone().into())
                .await
                .expect("stage");
        }
        crate::operations::metadata_commit::apply_snapshot_updates(
            &url,
            &mut table,
            &prepared.updates,
            crate::operations::metadata_commit::PreviousMetadataFile::ObjectPath(
                "metadata/v1.metadata.json",
            ),
        )
        .expect("apply");
        let repeated = operation()
            .prepare(&store, &url, &table, output_schema())
            .await
            .expect("repeat");
        assert!(repeated.manifests.is_empty());
        assert!(repeated.updates.is_empty());
        assert_eq!(
            repeated.output,
            output(output_schema(), 0, 0).expect("output")
        );
    }

    #[tokio::test]
    async fn oversized_existing_singletons_are_stable_but_added_entries_are_normalized() {
        for status in [ManifestStatus::Existing, ManifestStatus::Added] {
            for count in [1, 4] {
                let inputs = (0..count)
                    .map(|i| {
                        let mut entry = entry(i, FormatVersion::V2);
                        entry.status = status;
                        (0, vec![entry])
                    })
                    .collect();
                let (store, url, mut metadata, _) =
                    rewrite_fixture(FormatVersion::V2, inputs, false).await;
                metadata
                    .properties
                    .insert(TARGET_SIZE_PROPERTY.into(), "1".into());
                let prepared = operation()
                    .prepare(&store, &url, &metadata, output_schema())
                    .await
                    .expect("prepare");
                if status == ManifestStatus::Existing {
                    assert!(prepared.manifests.is_empty());
                    assert!(prepared.updates.is_empty());
                    assert!(prepared.requirements.is_empty());
                    assert_eq!(
                        prepared.output,
                        output(output_schema(), 0, 0).expect("output")
                    );
                } else {
                    assert_eq!(prepared.manifests.len(), count as usize + 1);
                    assert!(!prepared.updates.is_empty());
                }
            }
        }
    }

    #[test]
    fn rolling_rewrite_preserves_file_identity_and_entry_lineage() {
        for version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
            let metadata = ManifestMetadata::new(
                Arc::new(Schema::builder().build().expect("schema")),
                0,
                PartitionSpec::unpartitioned_spec(),
                version,
                ManifestContentType::Data,
            );
            let entries = vec![entry(1, version), entry(2, version), entry(3, version)];
            for target_size in [1, DEFAULT_TARGET_SIZE] {
                let output =
                    encode_manifests(&metadata, &entries, target_size, 9, 20).expect("encode");
                assert_eq!(output.len(), if target_size == 1 { 3 } else { 1 });
                let mut actual = vec![];
                for EncodedManifest {
                    descriptor, bytes, ..
                } in output
                {
                    assert_eq!(descriptor.added_files_count, Some(0));
                    assert_eq!(descriptor.deleted_files_count, Some(0));
                    assert_eq!(descriptor.added_snapshot_id, 20);
                    assert_eq!(descriptor.manifest_length, bytes.len() as i64);
                    let manifest = Manifest::parse_avro(&bytes).expect("manifest");
                    actual.extend(
                        manifest
                            .entries()
                            .iter()
                            .map(|entry| entry.as_ref().clone()),
                    );
                }
                for (actual, original) in actual.iter().zip(&entries) {
                    assert_eq!(actual.status, crate::spec::ManifestStatus::Existing);
                    assert_eq!(actual.snapshot_id, original.snapshot_id);
                    assert_eq!(actual.data_file, original.data_file);
                    if version != FormatVersion::V1 {
                        assert_eq!(actual.sequence_number, original.sequence_number);
                        assert_eq!(actual.file_sequence_number, original.file_sequence_number);
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn rewrite_named_partition_types_preserves_entries_and_raw_metrics() {
        use object_store::memory::InMemory;
        use object_store::path::Path;

        use crate::spec::{NestedField, Transform, Type};

        for (primitive, value) in [
            (
                PrimitiveType::Fixed(3),
                PrimitiveLiteral::Binary(b"abc".to_vec()),
            ),
            (
                PrimitiveType::Uuid,
                PrimitiveLiteral::UInt128(0x00112233_4455_6677_8899_aabbccddeeff),
            ),
            (
                PrimitiveType::Decimal {
                    precision: 9,
                    scale: 2,
                },
                PrimitiveLiteral::Int128(1234),
            ),
        ] {
            let store = StoreContext::new(
                Arc::new(InMemory::new()),
                &url::Url::parse("memory://bucket/table/").expect("URL"),
            )
            .expect("store");
            // Repeated fixed/UUID/decimal types also exercise named-schema references.
            let schema = Schema::builder()
                .with_fields([
                    Arc::new(NestedField::optional(
                        1,
                        "p",
                        Type::Primitive(primitive.clone()),
                    )),
                    Arc::new(NestedField::optional(
                        2,
                        "q",
                        Type::Primitive(primitive.clone()),
                    )),
                ])
                .build()
                .expect("schema");
            let spec = PartitionSpec::builder()
                .add_field(1, "p", Transform::Identity)
                .add_field(2, "q", Transform::Identity)
                .build();
            let metadata = ManifestMetadata::new(
                Arc::new(schema),
                0,
                spec,
                FormatVersion::V2,
                ManifestContentType::Data,
            );
            let mut original = vec![];
            let mut live = vec![];
            let input = ManifestReadBudget::new(MAX_INPUT_BYTES, MAX_ENTRIES);
            for index in 1..=2 {
                let mut entry = entry(index, FormatVersion::V2);
                entry.data_file.partition = vec![Some(Literal::Primitive(value.clone())); 2];
                entry
                    .data_file
                    .lower_bounds
                    .insert(1, Datum::new(primitive.clone(), value.clone()));
                entry
                    .data_file
                    .upper_bounds
                    .insert(1, Datum::new(primitive.clone(), value.clone()));
                // This bound is deliberately absent from the schema and the typed scan projection.
                entry.data_file.lower_bounds.insert(
                    999,
                    Datum::new(
                        PrimitiveType::Binary,
                        PrimitiveLiteral::Binary(vec![0xff, 0, 0x80]),
                    ),
                );
                entry.data_file.key_metadata = Some(vec![1, 2, 3]);
                original.push(entry.clone());
                let mut writer = ManifestWriter::new(Some(index + 10), None, metadata.clone());
                writer.add_entry(entry);
                // The writer uses Iceberg's length-prefixed FixedByteBufferWriter layout,
                // while the declared schema says fixed. A bare Avro reader cannot read it.
                let bytes = writer.to_avro_bytes_v2().expect("manifest bytes");
                let path = format!("metadata/input-{index}.avro");
                let descriptor = writer
                    .into_manifest_file(path.clone(), index, index + 10)
                    .expect("descriptor");
                store
                    .prefixed
                    .put(&Path::from(path), bytes.into())
                    .await
                    .expect("write input");
                live.extend(
                    read_entries(&store, &descriptor, &input)
                        .await
                        .expect("read input")
                        .1,
                );
            }
            assert_eq!(live, original);
            let output =
                encode_manifests(&metadata, &live, DEFAULT_TARGET_SIZE, 3, 20).expect("rewrite");
            assert_eq!(output.len(), 1);
            let EncodedManifest {
                mut descriptor,
                bytes,
                ..
            } = output.into_iter().next().expect("one manifest");
            descriptor.manifest_path = "metadata/rewritten.avro".into();
            store
                .prefixed
                .put(&Path::from(descriptor.manifest_path.as_str()), bytes.into())
                .await
                .expect("write output");
            for entry in &mut original {
                entry.status = ManifestStatus::Existing;
            }
            assert_eq!(
                read_entries(&store, &descriptor, &input)
                    .await
                    .expect("read rewritten")
                    .1,
                original
            );
            assert_eq!(descriptor.existing_files_count, Some(2));
            assert_eq!(descriptor.min_sequence_number, 1);
        }
    }
}
