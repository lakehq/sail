// SPDX-License-Identifier: Apache-2.0

use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap};

use futures::{StreamExt, TryStreamExt};
use sail_common_datafusion::datasource::OptionLayer;

use super::{CreatedPathCleanup, SnapshotProducer};
use crate::error::DataSourceResult;
use crate::io::{DEFAULT_MANIFEST_FETCH_CONCURRENCY, ManifestReadBudget, StoreContext};
use crate::options::r#gen::IcebergWritePartialOptions;
use crate::options::{BuildPartialOptions, PartialOptions};
use crate::spec::{
    DataContentType, FormatVersion, ManifestContentType, ManifestEntry, ManifestFile,
    ManifestMetadata, ManifestStatus, ManifestWriter,
};

#[derive(Default)]
pub(crate) struct ManifestMerge {
    enabled: bool,
    min_count: usize,
    target_size: u64,
}

/// Size the actual Avro payload before packing. Only publish manifests selected for the list.
#[derive(Debug)]
pub(crate) struct ManifestInput {
    pub(super) file: ManifestFile,
    pending: Option<(ManifestWriter, Vec<u8>)>,
}

impl ManifestInput {
    pub(crate) fn retained(file: ManifestFile) -> Self {
        Self {
            file,
            pending: None,
        }
    }

    pub(crate) fn new(
        writer: ManifestWriter,
        sequence_number: i64,
        snapshot_id: i64,
        first_row_id: Option<i64>,
    ) -> Result<Self, String> {
        let bytes = writer.to_avro_bytes_v2()?;
        let mut file =
            writer
                .clone()
                .into_manifest_file(String::new(), sequence_number, snapshot_id)?;
        file.manifest_length = i64::try_from(bytes.len())
            .map_err(|_| "Iceberg manifest length exceeds i64".to_string())?;
        file.first_row_id = first_row_id;
        Ok(Self {
            file,
            pending: Some((writer, bytes)),
        })
    }

    async fn into_entries(
        self,
        store: &StoreContext,
        budget: &ManifestReadBudget,
    ) -> Result<(ManifestMetadata, Vec<ManifestEntry>), String> {
        if let Some((writer, _)) = self.pending {
            let (entries, header) = writer.finish().into_parts();
            let entries = entries
                .into_iter()
                .map(std::sync::Arc::unwrap_or_clone)
                .collect::<Vec<_>>();
            Ok((header, entries))
        } else {
            let (header, entries, _) =
                crate::procedure::read_manifest_for_rewrite(store, &self.file, budget)
                    .await
                    .map_err(|error| error.to_string())?;
            Ok((header, entries))
        }
    }

    pub(crate) fn into_output(self) -> (ManifestFile, Option<Vec<u8>>) {
        (self.file, self.pending.map(|(_, bytes)| bytes))
    }

    pub(super) async fn write(
        self,
        producer: &SnapshotProducer<'_>,
        store: &StoreContext,
        cleanup: &mut CreatedPathCleanup,
    ) -> Result<ManifestFile, String> {
        let (mut file, bytes) = self.into_output();
        if let Some(bytes) = bytes {
            let filename = format!("manifest-{}.avro", uuid::Uuid::new_v4());
            file.manifest_path = producer
                .put_metadata_artifact(store, &filename, bytes, cleanup)
                .await?;
        }
        Ok(file)
    }
}

impl ManifestMerge {
    pub(crate) fn from_properties(properties: &HashMap<String, String>) -> DataSourceResult<Self> {
        // Re-read the table settings on each commit attempt, including path-table writes.
        let items = properties
            .iter()
            .filter(|(key, _)| key.starts_with("commit.manifest"))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        let mut options = IcebergWritePartialOptions::initialize();
        options.snapshot_properties = Some(Default::default());
        options.merge(OptionLayer::TablePropertyList { items }.build_partial_options()?);
        let options = options.finalize()?;
        Ok(Self {
            enabled: options.commit_manifest_merge_enabled,
            min_count: options.commit_manifest_min_count_to_merge,
            target_size: options.commit_manifest_target_size_bytes,
        })
    }

    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/212aa894e919ff9fdf89160da4aadcbe6858ac01/core/src/main/java/org/apache/iceberg/ManifestMergeManager.java#L79-L185
    pub(crate) fn bins(&self, inputs: Vec<ManifestInput>) -> Vec<Vec<ManifestInput>> {
        let (data, deletes): (Vec<_>, Vec<_>) = inputs
            .into_iter()
            // A delete-only manifest is needed only by the snapshot that deleted the files.
            .filter(|input| {
                input.pending.is_some() || super::active_file_count(&input.file) != Some(0)
            })
            .partition(|input| input.file.content == ManifestContentType::Data);
        let mut bins = Vec::new();
        for inputs in [data, deletes] {
            if !self.enabled {
                bins.extend(inputs.into_iter().map(|input| vec![input]));
                continue;
            }
            let Some(first) = inputs.first() else {
                continue;
            };
            let first_spec = first.file.partition_spec_id;
            let mut groups = BTreeMap::<_, Vec<_>>::new();
            for input in inputs {
                groups
                    .entry(Reverse(input.file.partition_spec_id))
                    .or_default()
                    .push(input);
            }
            for (Reverse(spec), mut group) in groups {
                // Pack backwards with a lookback of one, leaving the newest bin underfilled.
                let start = bins.len();
                while !group.is_empty() {
                    let mut index = group.len() - 1;
                    let mut size = group[index].file.manifest_length as u64;
                    while index > 0 {
                        size = size.saturating_add(group[index - 1].file.manifest_length as u64);
                        if size > self.target_size {
                            break;
                        }
                        index -= 1;
                    }
                    let bin = group.split_off(index);
                    // Only the bin with the first manifest of this content type has a minimum.
                    if spec == first_spec && index == 0 && bin.len() < self.min_count {
                        bins.extend(bin.into_iter().rev().map(|input| vec![input]));
                    } else {
                        bins.push(bin);
                    }
                }
                bins[start..].reverse();
            }
        }
        bins
    }
    // SPDX-SnippetEnd
}

impl SnapshotProducer<'_> {
    pub(crate) fn with_manifest_merge_properties(
        mut self,
        properties: &HashMap<String, String>,
    ) -> DataSourceResult<Self> {
        self.manifest_merge = ManifestMerge::from_properties(properties)?;
        Ok(self)
    }

    pub(super) async fn write_manifests(
        &self,
        store: &StoreContext,
        inputs: Vec<ManifestInput>,
        sequence_number: i64,
        snapshot_id: i64,
        version: FormatVersion,
        cleanup: &mut CreatedPathCleanup,
    ) -> Result<Vec<ManifestFile>, String> {
        let bins = self.manifest_merge.bins(inputs);
        let mut output = Vec::with_capacity(bins.len());
        for bin in bins {
            let input = merge_bin(store, bin, sequence_number, snapshot_id, version).await?;
            output.push(input.write(self, store, cleanup).await?);
        }
        Ok(output)
    }
}

pub(crate) async fn merge_bin(
    store: &StoreContext,
    bin: Vec<ManifestInput>,
    sequence_number: i64,
    snapshot_id: i64,
    version: FormatVersion,
) -> Result<ManifestInput, String> {
    if bin.len() == 1 {
        return bin
            .into_iter()
            .next()
            .ok_or_else(|| "Empty Iceberg manifest bin".into());
    }
    let first = &bin.first().ok_or("Empty Iceberg manifest bin")?.file;
    let spec_id = first.partition_spec_id;
    let content = first.content.clone();
    let mut metadata: Option<ManifestMetadata> = None;
    let mut entries = Vec::new();
    let budget = ManifestReadBudget::new(u64::MAX, usize::MAX);
    let entry_futures: Vec<_> = bin
        .into_iter()
        .map(|input| {
            let budget = &budget;
            async move { input.into_entries(store, budget).await }
        })
        .collect();
    let loaded = futures::stream::iter(entry_futures)
        .buffered(DEFAULT_MANIFEST_FETCH_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;
    for (header, source) in loaded {
        if header.partition_spec.spec_id() != spec_id
            || header.content != content
            || metadata
                .as_ref()
                .is_some_and(|other| other.partition_spec != header.partition_spec)
        {
            return Err(
                "Iceberg manifest header does not match its partition spec or content".into(),
            );
        }
        if metadata
            .as_ref()
            .is_none_or(|current| current.schema.schema_id() < header.schema.schema_id())
        {
            metadata = Some(header);
        }
        for mut entry in source {
            if (entry.data_file.content == DataContentType::Data)
                != (content == ManifestContentType::Data)
            {
                return Err("Iceberg manifest contains a file with incompatible content".into());
            }
            // Imported partition manifests can inherit the current snapshot ID.
            entry.snapshot_id.get_or_insert(snapshot_id);
            // A merged manifest describes changes from this commit alone.
            if entry.snapshot_id != Some(snapshot_id) {
                if entry.status == ManifestStatus::Deleted {
                    continue;
                }
                entry.status = ManifestStatus::Existing;
            }
            entries.push(entry);
        }
    }
    let mut metadata = metadata.ok_or("Empty Iceberg manifest bin")?;
    metadata.format_version = version;
    metadata.schema_id = metadata.schema.schema_id();
    let mut writer = ManifestWriter::new(Some(snapshot_id), None, metadata);
    for entry in entries {
        writer.add_entry(entry);
    }
    ManifestInput::new(writer, sequence_number, snapshot_id, None)
}
