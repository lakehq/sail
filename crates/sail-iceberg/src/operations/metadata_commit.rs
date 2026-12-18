// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use bytes::Bytes;
use datafusion_common::{DataFusionError, Result, internal_err};
use object_store::ObjectStoreExt;
use object_store::path::Path;
use sail_common_datafusion::catalog::{LakehouseExecutionContext, MetadataPointerAuthority};
use sail_common_datafusion::error::CommitStateUnknownError;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::io::StoreContext;
use crate::spec::snapshots::MAIN_BRANCH;
use crate::spec::{MetadataLog, SnapshotLog, TableMetadata, TableUpdate};
use crate::table::metadata_loader::{
    MetadataFileCodec, encode_metadata_file, load_metadata_file_bytes,
    metadata_file_version_from_path, metadata_location_to_object_path, relative_metadata_location,
    table_metadata_location, write_version_hint,
};
use crate::utils::metadata::metadata_files_from_version;

/// A refreshed pointer may refer to a different table created under the same name.
/// Check the bound identity before following an alias or preparing a new commit.
pub(crate) fn validate_rest_table_uuid(
    context: Option<&LakehouseExecutionContext>,
    metadata: &TableMetadata,
) -> Result<()> {
    // Property-based catalogs may expose arbitrary user properties as table IDs.
    if let Some(context) = context
        && context.pointer == MetadataPointerAuthority::IcebergRest
        && let Some(id) = context.table_identity.table_id.as_deref()
        && !metadata
            .table_uuid
            .is_some_and(|uuid| uuid::Uuid::parse_str(id).ok() == Some(uuid))
    {
        return datafusion_common::plan_err!("Catalog UUID does not match Iceberg table metadata");
    }
    Ok(())
}

/// A catalog refresh can pick up a concurrent SET LOCATION without changing
/// the snapshot ID. Do not stage files against the root from the old plan.
pub(crate) fn validate_catalog_write_location(
    table_url: &Url,
    metadata: &TableMetadata,
) -> Result<()> {
    if !metadata.properties.contains_key("write.metadata.path") {
        return Ok(());
    }
    let matches =
        sail_data_source::parse_absolute_directory_url(&metadata.location).is_some_and(|current| {
            crate::physical_plan::write_location::same_store(&current, table_url)
                && current.path().trim_end_matches('/') == table_url.path().trim_end_matches('/')
        });
    if !matches {
        return datafusion_common::plan_err!(
            "Iceberg table location changed from {table_url} to {}. Replan the operation",
            metadata.location
        );
    }
    Ok(())
}

/// Captured before changing candidate properties; never recomputed from a newer current version.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(crate) struct BaseMetadataCodec(MetadataFileCodec);

impl BaseMetadataCodec {
    pub(crate) fn capture(base: Option<&TableMetadata>) -> Result<Self> {
        Ok(Self(match base {
            Some(base) => MetadataFileCodec::from_properties(&base.properties)?,
            None => MetadataFileCodec::None,
        }))
    }
}

#[derive(Clone, Copy)]
pub(crate) enum MetadataFileStyle {
    // All participating Sail writers from the same immutable base contend on one key.
    Versioned(BaseMetadataCodec),
    Unique,
}

impl MetadataFileStyle {
    /// A pointer error cannot make already discoverable versioned metadata retryable.
    pub(crate) fn catalog_publication_error(
        self,
        path: &str,
        error: DataFusionError,
    ) -> DataFusionError {
        if matches!(self, Self::Unique)
            || matches!(&error, DataFusionError::External(source)
                if source.is::<CommitStateUnknownError>())
        {
            return error;
        }
        DataFusionError::External(Box::new(CommitStateUnknownError::with_source(
            format!("created {path} but could not update the catalog pointer"),
            error,
        )))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MetadataWriteOutcome {
    Written,
    Conflict,
}

/// Only Sail-authored metadata is subject to client-side retention. REST catalogs
/// apply updates and maintain their own log and files.
#[derive(Debug, Default)]
pub(crate) struct ExpiredMetadata {
    table_uuid: Option<uuid::Uuid>,
    files: Vec<(Path, i64)>,
}

impl ExpiredMetadata {
    /// The candidate already includes its immediate predecessor. Always keep it,
    /// even when the configured limit is zero or negative.
    fn trim(
        table_url: &Url,
        metadata: &mut TableMetadata,
        version: i32,
        style: MetadataFileStyle,
    ) -> Result<Self> {
        const MAX: &str = "write.metadata.previous-versions-max";
        const DELETE: &str = "write.metadata.delete-after-commit.enabled";
        if metadata.metadata_log.is_empty() {
            return Ok(Self::default());
        }
        let limit = metadata
            .properties
            .get(MAX)
            .map(|value| {
                value.parse::<i32>().map_err(|_| {
                    DataFusionError::Plan(format!("Invalid Iceberg {MAX} value: {value}"))
                })
            })
            .transpose()?
            .unwrap_or(100)
            .max(1) as usize;
        let count = metadata.metadata_log.len().saturating_sub(limit);
        if count == 0 {
            return Ok(Self::default());
        }
        if !metadata
            .properties
            .get(DELETE)
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
        {
            metadata.metadata_log.drain(..count);
            return Ok(Self::default());
        }
        // Path writes can start from a catalog file without advancing its pointer.
        // Registering a Hadoop table also leaves its versioned files discoverable.
        let versioned_directory = match style {
            MetadataFileStyle::Versioned(_) => {
                Some(crate::utils::url_to_object_path(table_url)?.join("metadata"))
            }
            MetadataFileStyle::Unique => None,
        };
        // Distinct URI spellings can refer to the same retained object.
        let retained = metadata.metadata_log[count..]
            .iter()
            .map(|entry| metadata_location_to_object_path(&entry.metadata_file))
            .collect::<Result<HashSet<_>>>();
        let files = metadata
            .metadata_log
            .drain(..count)
            .filter_map(|entry| {
                let location = &entry.metadata_file;
                let url = crate::utils::parse_absolute_url(location)
                    .or_else(|| crate::utils::file_url_from_absolute_path(location))?;
                if !crate::physical_plan::write_location::same_store(&url, table_url)
                    || url.query().is_some()
                    || url.fragment().is_some()
                    || metadata_file_version_from_path(location)? >= version
                {
                    return None;
                }
                let path = metadata_location_to_object_path(location).ok()?;
                let versioned = path.filename()?.starts_with('v');
                let owned = match &versioned_directory {
                    Some(dir) => versioned && path.parent().as_ref() == Some(dir),
                    None => !versioned,
                };
                (owned && !retained.as_ref().ok()?.contains(&path))
                    .then_some((path, entry.timestamp_ms))
            })
            .collect();
        Ok(Self {
            table_uuid: metadata.table_uuid,
            files,
        })
    }

    pub(crate) fn after_publication(
        self,
        store: StoreContext,
    ) -> Option<sail_common_datafusion::lakesource::LakeSourcePostCommit> {
        if self.files.is_empty() {
            return None;
        }
        Some(Box::pin(async move { self.delete(&store).await }))
    }

    /// Call only after publication, including any catalog pointer update, succeeds.
    /// A stale log or an inaccessible file must not compromise the committed table.
    pub(crate) async fn delete(self, store: &StoreContext) {
        let Some(uuid) = self.table_uuid else { return };
        for (path, timestamp_ms) in self.files {
            let result: Result<()> = async {
                let bytes = load_metadata_file_bytes(&store.base, path.as_ref()).await?;
                let previous = TableMetadata::from_json(&bytes)
                    .map_err(|error| DataFusionError::External(Box::new(error)))?;
                if previous.table_uuid == Some(uuid) && previous.last_updated_ms == timestamp_ms {
                    store.base.delete(&path).await?;
                }
                Ok(())
            }
            .await;
            if let Err(error) = result {
                log::warn!("Failed to clean up expired Iceberg metadata {path}: {error}");
            }
        }
    }
}

/// A prepared metadata object. Catalog pointer publication remains the caller's responsibility.
pub(crate) struct MetadataFileCommit {
    path: Path,
    location: String,
    use_base: bool,
    bytes: Bytes,
    version: i32,
    style: MetadataFileStyle,
    version_hint: String,
}

impl MetadataFileCommit {
    pub(crate) fn prepare_update(
        table_url: &Url,
        metadata: &mut TableMetadata,
        version: i32,
        style: MetadataFileStyle,
    ) -> Result<(Self, ExpiredMetadata)> {
        let expired = ExpiredMetadata::trim(table_url, metadata, version, style)?;
        let publication = Self::prepare(table_url, metadata, version, style)?;
        Ok((publication, expired))
    }

    pub(crate) fn prepare(
        table_url: &Url,
        metadata: &TableMetadata,
        version: i32,
        style: MetadataFileStyle,
    ) -> Result<Self> {
        let json = metadata
            .to_json()
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        // Validate the requested codec even when its physical encoding takes effect later.
        let requested_codec = MetadataFileCodec::from_properties(&metadata.properties)?;
        let (path, location, use_base, file_for_codec, version_hint) = match style {
            MetadataFileStyle::Versioned(base) => {
                // Filesystem tables still use this directory for manifests and
                // statistics. Reject invalid properties before publishing them.
                crate::physical_plan::write_location::resolve_metadata_directory(
                    &metadata.properties,
                    table_url,
                )?;
                let file = format!("metadata/v{version}{}", base.0.file_extension());
                let location = relative_metadata_location(table_url, &file)?;
                (
                    Path::from(file.clone()),
                    location,
                    false,
                    file,
                    version.to_string(),
                )
            }
            MetadataFileStyle::Unique => {
                let extension = requested_codec.file_extension();
                let name = format!("{version:05}-{}{extension}", uuid::Uuid::new_v4());
                if let Some(metadata_dir_url) =
                    crate::physical_plan::write_location::resolve_metadata_location_from_properties(
                        &metadata.properties,
                        table_url,
                    )?
                {
                    let location = crate::physical_plan::write_location::metadata_file_location(
                        &metadata_dir_url,
                        &name,
                    )?;
                    let object_path =
                        crate::table::metadata_loader::metadata_location_to_object_path(&location)?;
                    (object_path, location, true, name.clone(), name)
                } else {
                    let file = format!("metadata/{name}");
                    let location = relative_metadata_location(table_url, &file)?;
                    (Path::from(file.clone()), location, false, file, name)
                }
            }
        };
        let bytes = encode_metadata_file(&file_for_codec, &json)
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        Ok(Self {
            path,
            location,
            use_base,
            bytes: Bytes::from(bytes),
            version,
            style,
            version_hint,
        })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn location(&self) -> &str {
        &self.location
    }

    pub(crate) fn target_store<'a>(
        &self,
        store: &'a StoreContext,
    ) -> &'a Arc<dyn object_store::ObjectStore> {
        if self.use_base {
            &store.base
        } else {
            &store.prefixed
        }
    }

    pub(crate) async fn delete(&self, store: &StoreContext) -> object_store::Result<()> {
        self.target_store(store).delete(&self.path).await
    }

    /// Only definite conflicts may be retried; other errors can leave publication uncertain.
    pub(crate) async fn write(&self, store: &StoreContext) -> Result<MetadataWriteOutcome> {
        self.write_replacement(store).await
    }

    /// Failures here are definitely unpublished: no metadata PUT has been attempted.
    pub(crate) async fn replacement_version_exists(&self, store: &StoreContext) -> Result<bool> {
        // Catalog pointer publication, not directory discovery, orders unique metadata files.
        if matches!(self.style, MetadataFileStyle::Unique) {
            return Ok(false);
        }
        Ok(!metadata_files_from_version(store, self.version)
            .await?
            .is_empty())
    }

    /// Call after the separate preflight, marking publication started immediately before this.
    /// Never delete a version after it may have become visible.
    pub(crate) async fn write_replacement(
        &self,
        store: &StoreContext,
    ) -> Result<MetadataWriteOutcome> {
        let target = self.target_store(store);
        match target
            .put_opts(
                &self.path,
                self.bytes.clone().into(),
                object_store::PutOptions {
                    mode: object_store::PutMode::Create,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(_) => {}
            Err(error) => {
                // An internal retry can return AlreadyExists after the first PUT succeeded.
                // Only exact-object readback can resolve that lost acknowledgement.
                let observed = match target.get(&self.path).await {
                    Ok(object) => object.bytes().await.ok(),
                    Err(_) => None,
                };
                match observed {
                    Some(bytes) if bytes == self.bytes => {}
                    Some(_) if matches!(error, object_store::Error::AlreadyExists { .. }) => {
                        return Ok(MetadataWriteOutcome::Conflict);
                    }
                    // A missing object after a failed PUT is not proof of non-publication.
                    _ => {
                        return Err(match self.style {
                            MetadataFileStyle::Versioned(_) => DataFusionError::External(Box::new(
                                CommitStateUnknownError::with_source(
                                    format!(
                                        "could not confirm metadata publication at {}",
                                        self.path
                                    ),
                                    error,
                                ),
                            )),
                            MetadataFileStyle::Unique => DataFusionError::External(Box::new(error)),
                        });
                    }
                }
            }
        }
        if matches!(self.style, MetadataFileStyle::Versioned(_)) {
            self.confirm_versioned_write(store).await.map_err(|error| {
                DataFusionError::External(Box::new(CommitStateUnknownError::with_source(
                    format!("could not confirm metadata publication at {}", self.path),
                    error,
                )))
            })?;
        }
        Ok(MetadataWriteOutcome::Written)
    }

    async fn confirm_versioned_write(&self, store: &StoreContext) -> Result<()> {
        let files = metadata_files_from_version(store, self.version).await?;
        let mut matching = files.iter().filter(|(v, _)| *v == self.version);
        if matching.next().map(|(_, path)| path.as_str()) != Some(self.path.as_ref())
            || matching.next().is_some()
        {
            return datafusion_common::exec_err!(
                "Missing or ambiguous Iceberg metadata version {}",
                self.version
            );
        }

        // A delayed Create can reuse a key evicted by a later commit. Only a
        // successor that still references this file establishes publication.
        if let Some((version, path)) = files.iter().max_by_key(|(v, _)| *v)
            && *version > self.version
        {
            let bytes = load_metadata_file_bytes(&store.prefixed, path).await?;
            let latest = TableMetadata::from_json(&bytes)
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            if !latest
                .metadata_log
                .iter()
                .any(|entry| entry.metadata_file == self.location)
            {
                return datafusion_common::exec_err!(
                    "Iceberg metadata version {version} does not retain {}",
                    self.location
                );
            }
        }
        Ok(())
    }

    /// A pointer error cannot make an already discoverable versioned Create retryable.
    pub(crate) fn catalog_publication_error(&self, error: DataFusionError) -> DataFusionError {
        self.style
            .catalog_publication_error(self.path.as_ref(), error)
    }

    /// Hadoop readers follow an existing hint one version at a time. If the
    /// hint stays stale, preserve that chain even though the commit succeeded.
    /// Catalog-managed unique files do not rely on the hint.
    pub(crate) async fn write_hint(&self, store: &StoreContext) -> bool {
        self.use_base
            || write_version_hint(store, &self.version_hint).await
            || matches!(self.style, MetadataFileStyle::Unique)
    }
}

pub(crate) enum PreviousMetadataFile<'a> {
    /// An authoritative catalog pointer, which may be a URI or an absolute filesystem path.
    CatalogLocation(&'a str),
    /// An internal object-store key that must be resolved against the table location.
    ObjectPath(&'a str),
}

/// Record a file location, not the object-store key used to load the metadata.
pub(crate) fn previous_metadata_log_entry(
    table_url: &Url,
    previous_metadata_file: PreviousMetadataFile<'_>,
    previous_timestamp_ms: i64,
) -> Result<MetadataLog> {
    Ok(MetadataLog {
        timestamp_ms: previous_timestamp_ms,
        metadata_file: match previous_metadata_file {
            PreviousMetadataFile::CatalogLocation(location) => location.to_string(),
            PreviousMetadataFile::ObjectPath(path) => table_metadata_location(table_url, path)?,
        },
    })
}

/// Apply snapshot actions and record the previous metadata version exactly once.
pub(crate) fn apply_snapshot_updates(
    table_url: &Url,
    metadata: &mut TableMetadata,
    updates: &[TableUpdate],
    previous_metadata_file: PreviousMetadataFile<'_>,
) -> Result<()> {
    let previous_entry =
        previous_metadata_log_entry(table_url, previous_metadata_file, metadata.last_updated_ms)?;
    apply_snapshot_actions(metadata, updates)?;
    metadata.metadata_log.push(previous_entry);
    Ok(())
}

pub(crate) fn apply_snapshot_actions(
    metadata: &mut TableMetadata,
    updates: &[TableUpdate],
) -> Result<()> {
    let timestamp_ms = crate::utils::timestamp::monotonic_timestamp_ms();
    for update in updates {
        match update {
            TableUpdate::SetProperties { updates } => {
                metadata.properties.extend(updates.clone());
            }
            TableUpdate::AddSnapshot { snapshot } => {
                metadata.last_sequence_number = metadata
                    .last_sequence_number
                    .max(snapshot.sequence_number());
                if let Some(added_rows) = snapshot.added_rows {
                    metadata.advance_next_row_id(added_rows);
                }
                metadata.snapshots.push(snapshot.clone());
            }
            TableUpdate::SetSnapshotRef {
                ref_name,
                reference,
            } => {
                if ref_name == MAIN_BRANCH {
                    metadata.current_snapshot_id = Some(reference.snapshot_id);
                    metadata.snapshot_log.push(SnapshotLog {
                        timestamp_ms,
                        snapshot_id: reference.snapshot_id,
                    });
                }
                metadata.refs.insert(ref_name.clone(), reference.clone());
            }
            TableUpdate::RemoveSnapshotRef { ref_name } => {
                metadata.refs.remove(ref_name);
            }
            TableUpdate::RemoveSnapshots { snapshot_ids } => {
                let ids: std::collections::HashSet<_> = snapshot_ids.iter().copied().collect();
                if metadata
                    .current_snapshot_id
                    .is_some_and(|id| ids.contains(&id))
                    || metadata
                        .refs
                        .values()
                        .any(|reference| ids.contains(&reference.snapshot_id))
                {
                    return internal_err!("Cannot remove a referenced Iceberg snapshot");
                }
                metadata
                    .snapshots
                    .retain(|snapshot| !ids.contains(&snapshot.snapshot_id));
                metadata
                    .statistics
                    .retain(|file| !ids.contains(&file.snapshot_id));
                metadata
                    .partition_statistics
                    .retain(|file| !ids.contains(&file.snapshot_id));
                if let Some(last) = metadata
                    .snapshot_log
                    .iter()
                    .rposition(|entry| ids.contains(&entry.snapshot_id))
                {
                    metadata.snapshot_log.drain(..=last);
                }
            }
            TableUpdate::RemoveSchemas { schema_ids } => {
                if schema_ids.contains(&metadata.current_schema_id) {
                    return internal_err!("Cannot remove the current Iceberg schema");
                }
                metadata
                    .schemas
                    .retain(|schema| !schema_ids.contains(&schema.schema_id()));
            }
            TableUpdate::RemovePartitionSpecs { spec_ids } => {
                if spec_ids.contains(&metadata.default_spec_id) {
                    return internal_err!("Cannot remove the default Iceberg partition spec");
                }
                metadata
                    .partition_specs
                    .retain(|spec| !spec_ids.contains(&spec.spec_id()));
            }
            TableUpdate::SetStatistics { statistics } => {
                metadata
                    .statistics
                    .retain(|file| file.snapshot_id != statistics.snapshot_id);
                metadata.statistics.push(statistics.clone());
            }
            TableUpdate::SetPartitionStatistics {
                partition_statistics,
            } => {
                metadata
                    .partition_statistics
                    .retain(|file| file.snapshot_id != partition_statistics.snapshot_id);
                metadata
                    .partition_statistics
                    .push(partition_statistics.clone());
            }
            TableUpdate::RemoveStatistics { snapshot_id } => metadata
                .statistics
                .retain(|file| file.snapshot_id != *snapshot_id),
            TableUpdate::RemovePartitionStatistics { snapshot_id } => metadata
                .partition_statistics
                .retain(|file| file.snapshot_id != *snapshot_id),
            _ => return internal_err!("Unsupported Iceberg snapshot metadata update"),
        }
    }
    metadata.last_updated_ms = timestamp_ms;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::operations::replacement_test_support::{ReplacementFault, ReplacementStore};

    #[test]
    fn default_retention_logs_one_hundred_previous_versions_without_deleting()
    -> Result<(), Box<dyn std::error::Error>> {
        let url = Url::parse("memory:///table/")?;
        let mut metadata = crate::operations::bootstrap::empty_table_metadata(
            &url,
            crate::spec::Schema::builder().build()?,
            crate::spec::PartitionSpec::unpartitioned_spec(),
            &[],
        )?;
        metadata.metadata_log = (1..=101)
            .map(|n| MetadataLog {
                timestamp_ms: n,
                metadata_file: format!("memory:///table/metadata/v{n}.metadata.json"),
            })
            .collect();
        let style = MetadataFileStyle::Versioned(BaseMetadataCodec::capture(None)?);
        let expired = ExpiredMetadata::trim(&url, &mut metadata, 102, style)?;
        assert!(expired.files.is_empty());
        assert_eq!(metadata.metadata_log.len(), 100);
        assert_eq!(metadata.metadata_log[0].timestamp_ms, 2);
        assert_eq!(metadata.metadata_log[99].timestamp_ms, 101);
        Ok(())
    }

    #[tokio::test]
    async fn retention_protects_retained_aliases_and_unrelated_files()
    -> Result<(), Box<dyn std::error::Error>> {
        let table = Url::parse("memory://bucket/table/")?;
        let base = Arc::new(crate::io::test_store::TestStore::new(Arc::new(
            object_store::memory::InMemory::new(),
        )));
        let store = StoreContext::new(base.clone(), &table)?;
        let mut metadata = crate::operations::bootstrap::empty_table_metadata(
            &table,
            crate::spec::Schema::builder().build()?,
            crate::spec::PartitionSpec::unpartitioned_spec(),
            &[
                ("write.metadata.previous-versions-max".into(), "1".into()),
                (
                    "write.metadata.delete-after-commit.enabled".into(),
                    "true".into(),
                ),
            ],
        )?;
        let mut foreign = metadata.clone();
        foreign.table_uuid = Some(uuid::Uuid::new_v4());
        for n in 1..=5 {
            let path = Path::from(format!("table/metadata/v{n}.metadata.json"));
            let stored = if n == 1 { &foreign } else { &metadata };
            base.put(&path, stored.to_json()?.into()).await?;
        }
        let external = Path::from("another/metadata/v3.metadata.json");
        base.put(&external, metadata.to_json()?.into()).await?;
        metadata.metadata_log = [
            "memory://bucket/another/metadata/v3.metadata.json", // outside this table root
            "memory://bucket/table/metadata/v1.metadata.json",   // another table
            "memory://other/table/metadata/v2.metadata.json",    // same key on a different store
            "memory://bucket/table/metadata/v3.metadata.json",   // expired
            "memory://bucket/table/metadata/v4.metadata.json",   // alias of the retained file
            "memory://bucket/table/metadata/v5.metadata.json",   // current version
            "memory://bucket/table/./metadata/v4.metadata.json",
        ]
        .map(|location| MetadataLog {
            metadata_file: location.to_string(),
            timestamp_ms: metadata.last_updated_ms,
        })
        .to_vec();
        let catalog =
            ExpiredMetadata::trim(&table, &mut metadata.clone(), 5, MetadataFileStyle::Unique)?;
        assert!(catalog.files.is_empty());
        let style = MetadataFileStyle::Versioned(BaseMetadataCodec::capture(None)?);
        ExpiredMetadata::trim(&table, &mut metadata, 5, style)?
            .delete(&store)
            .await;
        assert_eq!(
            *base.deletes.lock().map_err(|e| e.to_string())?,
            vec![Path::from("table/metadata/v3.metadata.json")]
        );
        Ok(())
    }

    #[tokio::test]
    #[expect(clippy::expect_used)]
    async fn replacement_storage_requires_exact_readback_and_never_deletes_unknown()
    -> Result<(), Box<dyn std::error::Error>> {
        for fault in [
            ReplacementFault::LostAck,
            ReplacementFault::PutThenAlreadyExists,
            ReplacementFault::DifferentBytes,
            ReplacementFault::Missing,
            ReplacementFault::ConditionalConflict,
            ReplacementFault::CompetingVersion,
            ReplacementFault::ReadbackFailure,
            ReplacementFault::PostflightList,
        ] {
            let store = Arc::new(ReplacementStore::new(fault));
            let context = StoreContext::new(store.clone(), &Url::parse("memory:///table")?)?;
            let publication = MetadataFileCommit {
                path: Path::from("metadata/v2.metadata.json"),
                location: "memory:///table/metadata/v2.metadata.json".into(),
                use_base: false,
                bytes: Bytes::from_static(b"exact prepared metadata"),
                version: 2,
                style: MetadataFileStyle::Versioned(BaseMetadataCodec::capture(None)?),
                version_hint: "2".into(),
            };
            assert!(!publication.replacement_version_exists(&context).await?);
            let result = publication.write_replacement(&context).await;
            match fault {
                ReplacementFault::LostAck | ReplacementFault::PutThenAlreadyExists => {
                    assert_eq!(result?, MetadataWriteOutcome::Written)
                }
                ReplacementFault::ConditionalConflict => {
                    assert_eq!(result?, MetadataWriteOutcome::Conflict)
                }
                _ => {
                    let error = result.expect_err("unresolved publication");
                    crate::io::test_store::assert_commit_retryability(&error, true);
                }
            }
            let stored = store
                .inner
                .get(&Path::from("table/metadata/v2.metadata.json"))
                .await;
            match fault {
                ReplacementFault::Missing => assert!(stored.is_err()),
                ReplacementFault::LostAck
                | ReplacementFault::PutThenAlreadyExists
                | ReplacementFault::CompetingVersion
                | ReplacementFault::ReadbackFailure
                | ReplacementFault::PostflightList => {
                    assert_eq!(stored?.bytes().await?, publication.bytes)
                }
                _ => assert_eq!(
                    stored?.bytes().await?,
                    Bytes::from_static(b"different metadata")
                ),
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn replacement_storage_existing_version_is_a_non_destructive_conflict()
    -> Result<(), Box<dyn std::error::Error>> {
        let store = StoreContext::new(
            Arc::new(object_store::memory::InMemory::new()),
            &Url::parse("memory:///table")?,
        )?;
        let publication = MetadataFileCommit {
            path: Path::from("metadata/v2.metadata.json"),
            location: "memory:///table/metadata/v2.metadata.json".into(),
            use_base: false,
            bytes: Bytes::from_static(b"prepared"),
            version: 2,
            style: MetadataFileStyle::Versioned(BaseMetadataCodec::capture(None)?),
            version_hint: "2".into(),
        };
        assert!(!publication.replacement_version_exists(&store).await?);
        assert_eq!(
            publication.write_replacement(&store).await?,
            MetadataWriteOutcome::Written
        );
        assert!(publication.replacement_version_exists(&store).await?);
        assert_eq!(
            store.prefixed.get(&publication.path).await?.bytes().await?,
            publication.bytes
        );
        Ok(())
    }

    #[tokio::test]
    #[expect(clippy::expect_used)]
    async fn create_errors_preserve_style_publication_and_retry_semantics() {
        use std::sync::Arc;
        use std::sync::atomic::Ordering;

        use object_store::ObjectStoreExt;

        use crate::io::test_store::{PutFault, TestStore, assert_commit_retryability};
        use crate::spec::{FormatVersion, PartitionSpec, Schema};

        for style in [
            MetadataFileStyle::Versioned(BaseMetadataCodec::capture(None).expect("base codec")),
            MetadataFileStyle::Unique,
        ] {
            for fault in [
                PutFault::Reject,
                PutFault::LostAckUnreadable,
                PutFault::Collision,
            ] {
                let url = Url::parse("memory://bucket/table/").expect("URL");
                let store =
                    StoreContext::new(Arc::new(object_store::memory::InMemory::new()), &url)
                        .expect("store");
                let metadata: TableMetadata = serde_json::from_value(serde_json::json!({
                    "format-version": FormatVersion::V2,
                    "location": url.as_str(),
                    "last-updated-ms": 0, "last-column-id": 0,
                    "schemas": [Schema::builder().build().expect("schema")],
                    "current-schema-id": 0,
                    "partition-specs": [PartitionSpec::unpartitioned_spec()]
                }))
                .expect("metadata");
                let prepared =
                    MetadataFileCommit::prepare(&url, &metadata, 2, style).expect("prepare");
                let mut injected = TestStore::new(store.base);
                injected.fault = Some((".metadata.json".into(), fault));
                let injected = Arc::new(injected);
                let store = StoreContext::new(injected.clone(), &url).expect("store");
                let result = prepared.write(&store).await;
                {
                    let error = result.expect_err("unresolved Create error");
                    let versioned = matches!(style, MetadataFileStyle::Versioned(_));
                    assert_commit_retryability(&error, versioned);
                    let source = match &error {
                        DataFusionError::External(source) => Some(source),
                        _ => None,
                    }
                    .expect("external error");
                    let original = if versioned {
                        std::error::Error::source(
                            source
                                .downcast_ref::<CommitStateUnknownError>()
                                .expect("typed unknown"),
                        )
                        .expect("source")
                    } else {
                        source.as_ref()
                    };
                    assert!(original.is::<object_store::Error>());
                    assert!(
                        original
                            .source()
                            .expect("I/O source")
                            .is::<std::io::Error>()
                    );
                }
                assert_eq!(injected.puts.load(Ordering::SeqCst), 1);
                assert!(injected.deletes.lock().expect("deletes").is_empty());
                let reader = StoreContext::new(injected.inner.clone(), &url).expect("reader");
                assert_eq!(
                    reader.prefixed.head(prepared.path()).await.is_ok(),
                    matches!(fault, PutFault::LostAckUnreadable)
                );
            }
        }
    }

    #[tokio::test]
    async fn normal_publication_reconciles_exact_bytes_and_rejects_other_bytes()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::io::test_store::{PutFault, TestStore};
        for style in [
            MetadataFileStyle::Versioned(BaseMetadataCodec::capture(None)?),
            MetadataFileStyle::Unique,
        ] {
            let url = Url::parse("memory:///table")?;
            let mut injected = TestStore::new(Arc::new(object_store::memory::InMemory::new()));
            injected.fault = Some((".metadata.json".into(), PutFault::LostAck));
            let injected = Arc::new(injected);
            let store = StoreContext::new(injected.clone(), &url)?;
            let mut publication = MetadataFileCommit {
                path: Path::from("metadata/v2.metadata.json"),
                location: "memory:///table/metadata/v2.metadata.json".into(),
                use_base: false,
                bytes: Bytes::from_static(b"prepared"),
                version: 2,
                style,
                version_hint: "2".into(),
            };
            assert_eq!(
                publication.write(&store).await?,
                MetadataWriteOutcome::Written
            );
            // An internal retry's AlreadyExists is also resolved by exact readback.
            assert_eq!(
                publication.write(&store).await?,
                MetadataWriteOutcome::Written
            );
            publication.bytes = Bytes::from_static(b"different candidate");
            assert_eq!(
                publication.write(&store).await?,
                MetadataWriteOutcome::Conflict
            );
            assert_eq!(
                store
                    .prefixed
                    .get(publication.path())
                    .await?
                    .bytes()
                    .await?,
                Bytes::from_static(b"prepared")
            );
            assert!(
                injected
                    .deletes
                    .lock()
                    .map_err(|e| e.to_string())?
                    .is_empty()
            );
        }
        Ok(())
    }

    #[test]
    fn previous_metadata_log_resolves_object_keys() -> Result<(), Box<dyn std::error::Error>> {
        for (table, key, expected) in [
            (
                "file:///tmp/table/",
                "tmp/table/metadata/v1.metadata.json",
                "file:///tmp/table/metadata/v1.metadata.json",
            ),
            (
                "file:///tmp/table/",
                "/tmp/table/metadata/v1.metadata.json",
                "file:///tmp/table/metadata/v1.metadata.json",
            ),
            (
                "s3://bucket/warehouse/table/",
                "warehouse/table/metadata/v1.metadata.json",
                "s3://bucket/warehouse/table/metadata/v1.metadata.json",
            ),
            (
                "s3://bucket/warehouse/table/",
                "metadata/v1.metadata.json",
                "s3://bucket/warehouse/table/metadata/v1.metadata.json",
            ),
            (
                "file:///C:/warehouse/table/",
                "C:/warehouse/table/metadata/v1.metadata.json",
                "file:///C:/warehouse/table/metadata/v1.metadata.json",
            ),
            (
                "file:///C:/warehouse/table/",
                "warehouse/table/metadata/v1.metadata.json",
                "file:///C:/warehouse/table/metadata/v1.metadata.json",
            ),
        ] {
            let entry = previous_metadata_log_entry(
                &Url::parse(table)?,
                PreviousMetadataFile::ObjectPath(key),
                123,
            )?;
            assert_eq!(entry.metadata_file, expected);
            assert_eq!(entry.timestamp_ms, 123);
        }
        Ok(())
    }

    #[test]
    fn previous_metadata_log_preserves_catalog_filesystem_locations()
    -> Result<(), Box<dyn std::error::Error>> {
        let table = Url::parse("file:///tmp/table/")?;
        for location in [
            "/tmp/external/old.metadata.json",
            "C:/external/old.metadata.json",
        ] {
            let entry = previous_metadata_log_entry(
                &table,
                PreviousMetadataFile::CatalogLocation(location),
                456,
            )?;
            assert_eq!(entry.metadata_file, location);
            assert_eq!(entry.timestamp_ms, 456);
        }
        Ok(())
    }

    #[test]
    fn previous_metadata_log_preserves_absolute_locations() -> Result<(), Box<dyn std::error::Error>>
    {
        let table = Url::parse("s3://bucket/warehouse/table/")?;
        for location in [
            "s3://bucket/warehouse/table/metadata/v1.metadata.json",
            "s3://bucket/external-root/metadata/v1.metadata.json",
            "s3://OTHER-BUCKET/external%25/%2f/space%20/hash%23/v1.metadata.json",
            "file:///outside/space name/percent%/v1.metadata.json",
            "file:///C:/outside/metadata/v1.metadata.json",
        ] {
            let entry = previous_metadata_log_entry(
                &table,
                PreviousMetadataFile::CatalogLocation(location),
                456,
            )?;
            assert_eq!(entry.metadata_file, location);
            assert_eq!(entry.timestamp_ms, 456);
        }
        Ok(())
    }

    #[test]
    fn previous_metadata_log_preserves_escaped_key_identity()
    -> Result<(), Box<dyn std::error::Error>> {
        for root in ["file:///", "s3://bucket/"] {
            // Object keys preserve URL escapes; decoding them would change the object identity.
            for directory in ["percent%", "percent%25", "slash%2F", "space%20", "hash%23"] {
                let table = Url::parse(&format!("{root}warehouse/{directory}/"))?;
                let key = format!("warehouse/{directory}/metadata/v1.metadata.json");
                let entry = previous_metadata_log_entry(
                    &table,
                    PreviousMetadataFile::ObjectPath(&key),
                    789,
                )?;
                assert_eq!(entry.metadata_file, format!("{root}{key}"));
                assert_eq!(
                    crate::utils::url_to_object_path(&Url::parse(&entry.metadata_file)?)?.as_ref(),
                    key
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn unique_metadata_commit_honors_write_metadata_path()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::spec::{FormatVersion, PartitionSpec, Schema};

        let table = Url::parse("s3://bucket/warehouse/table/")?;
        let custom_meta = "s3://bucket/warehouse/table/custom_meta";
        let mut metadata: TableMetadata = serde_json::from_value(serde_json::json!({
            "format-version": FormatVersion::V2,
            "location": table.as_str(),
            "last-updated-ms": 0,
            "last-column-id": 0,
            "schemas": [Schema::builder().build()?],
            "current-schema-id": 0,
            "partition-specs": [PartitionSpec::unpartitioned_spec()]
        }))?;
        let named_metadata = Url::parse("s3://bucket/metadata/")?;
        for style in [
            MetadataFileStyle::Unique,
            MetadataFileStyle::Versioned(BaseMetadataCodec::capture(None)?),
        ] {
            let commit = MetadataFileCommit::prepare(&named_metadata, &metadata, 0, style)?;
            assert_eq!(
                commit.location(),
                named_metadata.join(commit.path().as_ref())?.as_str()
            );
        }

        metadata
            .properties
            .insert("write.metadata.path".to_string(), custom_meta.to_string());

        let base = Arc::new(object_store::memory::InMemory::new());
        let store = StoreContext::new(base.clone(), &table)?;
        let commit = MetadataFileCommit::prepare(&table, &metadata, 0, MetadataFileStyle::Unique)?;

        assert!(
            commit
                .location()
                .starts_with(&format!("{custom_meta}/00000-")),
            "unexpected metadata location: {}",
            commit.location()
        );
        assert_eq!(
            commit.write_replacement(&store).await?,
            MetadataWriteOutcome::Written
        );
        assert!(base.head(commit.path()).await.is_ok());

        // Custom metadata paths skip writing a table-local version-hint.text.
        commit.write_hint(&store).await;
        assert!(
            store
                .prefixed
                .head(&Path::from("metadata/version-hint.text"))
                .await
                .is_err()
        );

        commit.delete(&store).await?;
        assert!(base.head(commit.path()).await.is_err());

        // Also cover a path outside table_url, a relative path, and a file:// path.
        for (table_str, configured_path, expected_prefix) in [
            (
                "s3://bucket/warehouse/table/",
                "s3://bucket/external-meta",
                "s3://bucket/external-meta/00001-",
            ),
            (
                "s3://bucket/warehouse/table/",
                "relative-meta",
                "s3://bucket/warehouse/table/relative-meta/00001-",
            ),
            (
                "file:///tmp/iceberg/table/",
                "file:///tmp/iceberg/external-meta",
                "file:///tmp/iceberg/external-meta/00001-",
            ),
        ] {
            let table_url = Url::parse(table_str)?;
            let mut case_metadata = metadata.clone();
            case_metadata.location = table_url.to_string();
            case_metadata.properties.insert(
                "write.metadata.path".to_string(),
                configured_path.to_string(),
            );
            let case_base = Arc::new(object_store::memory::InMemory::new());
            let case_store = StoreContext::new(case_base.clone(), &table_url)?;
            let case_commit = MetadataFileCommit::prepare(
                &table_url,
                &case_metadata,
                1,
                MetadataFileStyle::Unique,
            )?;
            assert!(
                case_commit.location().starts_with(expected_prefix),
                "expected prefix {expected_prefix}, got {}",
                case_commit.location()
            );
            assert_eq!(
                case_commit.write_replacement(&case_store).await?,
                MetadataWriteOutcome::Written
            );
            assert!(case_base.head(case_commit.path()).await.is_ok());
            case_commit.write_hint(&case_store).await;
            assert!(
                case_store
                    .prefixed
                    .head(&Path::from("metadata/version-hint.text"))
                    .await
                    .is_err()
            );
        }
        Ok(())
    }
}
