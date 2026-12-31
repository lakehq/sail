// SPDX-License-Identifier: Apache-2.0

//! Snapshot retention and physical reachability cleanup. No candidate is a staged artifact.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use bytes::Bytes;
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result, plan_err};
use datafusion::execution::TaskContext;
use futures::{StreamExt, TryStreamExt, stream};
use object_store::ObjectStoreExt;
use object_store::path::Path;
pub(super) use sail_common_datafusion::catalog::iceberg::strip_trailing_slashes;
use sail_common_datafusion::catalog::onelake_paired_host;
use sail_common_datafusion::lakeprocedure::{LakeProcedureInvocation, LakeProcedureValue};
use sail_object_store::onelake_workspace;
use url::Url;

use super::arguments::{optional_bool, optional_i32};
use crate::io::{DEFAULT_MANIFEST_FETCH_CONCURRENCY, StoreContext, is_onelake_location};
use crate::spec::snapshots::{SnapshotReference, SnapshotRetention};
use crate::spec::{
    DataContentType, Manifest, ManifestList, ManifestStatus, TableMetadata, TableRequirement,
    TableUpdate,
};

// The coordinator holds path inventories, not file contents. Bound both inventory and fan-out.
#[cfg(test)]
mod tests;

pub(super) const MAX_PATHS: usize = 1_000_000;
pub(super) const MAX_DELETE_CONCURRENCY: usize = 256;
const DEFAULT_MAX_AGE_MS: i64 = 5 * 24 * 60 * 60 * 1000;

pub(crate) struct ExpireSnapshots {
    now_ms: i64,
    older_than_ms: Option<i64>,
    retain_last: Option<i32>,
    snapshot_ids: HashSet<i64>,
    clean_metadata: bool,
    concurrency: usize,
}

pub(crate) struct Expiration {
    candidates: Inventory,
    external_stores: HashMap<Url, Arc<dyn object_store::ObjectStore>>,
    concurrency: usize,
    table_uuid: Option<uuid::Uuid>,
    location: String,
}

#[derive(Default)]
struct Inventory {
    workspace: Option<Path>,
    paths: HashMap<FileLocation, InventoryEntry>,
    // Specs referenced by unselected (retained) snapshots.
    specs: HashSet<i32>,
}

#[derive(Clone, Eq, Hash, PartialEq)]
struct FileLocation {
    // None denotes the table store, including table-relative and same-bucket absolute paths.
    external_store: Option<Box<Url>>,
    path: Path,
}

impl From<Path> for FileLocation {
    fn from(path: Path) -> Self {
        Self {
            external_store: None,
            path,
        }
    }
}

struct InventoryEntry {
    kind: usize,
    selected: bool,
}

pub(crate) struct PreparedExpiration {
    pub(crate) requirements: Vec<TableRequirement>,
    pub(crate) updates: Vec<TableUpdate>,
    pub(crate) expiration: Expiration,
}

pub(super) fn gc_enabled(metadata: &TableMetadata) -> bool {
    metadata
        .properties
        .get("gc.enabled")
        .is_none_or(|value| value.eq_ignore_ascii_case("true"))
}

impl ExpireSnapshots {
    pub(crate) fn clean_expired_metadata(&self) -> bool {
        self.clean_metadata
    }

    pub(crate) fn from_invocation(invocation: &LakeProcedureInvocation) -> Result<Self> {
        let older_than_ms = match invocation.argument("older_than") {
            Some(LakeProcedureValue::TimestampMicros(value)) => Some(value.div_euclid(1000)),
            Some(LakeProcedureValue::Null) | None => None,
            _ => return plan_err!("older_than must be a timestamp"),
        };
        let retain_last = optional_i32(invocation, "retain_last")?;
        if retain_last.is_some_and(|value| value < 1) {
            return plan_err!("Number of snapshots to retain must be at least 1");
        }
        let concurrency = optional_i32(invocation, "max_concurrent_deletes")?.unwrap_or(1);
        if concurrency < 1 || concurrency as usize > MAX_DELETE_CONCURRENCY {
            return plan_err!(
                "max_concurrent_deletes must be between 1 and {MAX_DELETE_CONCURRENCY}"
            );
        }
        // Both modes iterate the bounded coordinator inventory without collecting file contents.
        let _stream_results = optional_bool(invocation, "stream_results")?;
        let snapshot_ids = match invocation.argument("snapshot_ids") {
            Some(LakeProcedureValue::Int64Array(values)) => {
                values.iter().flatten().copied().collect()
            }
            Some(LakeProcedureValue::Null) | None => HashSet::new(),
            _ => return plan_err!("snapshot_ids must be an array of longs"),
        };
        Ok(Self {
            now_ms: chrono::Utc::now().timestamp_millis(),
            older_than_ms,
            retain_last,
            snapshot_ids,
            clean_metadata: optional_bool(invocation, "clean_expired_metadata")?.unwrap_or(false),
            concurrency: concurrency as usize,
        })
    }

    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/212aa894e919ff9fdf89160da4aadcbe6858ac01/core/src/main/java/org/apache/iceberg/RemoveSnapshots.java#L213-L365
    fn select(&self, metadata: &TableMetadata) -> Result<(HashSet<i64>, Vec<String>)> {
        if !gc_enabled(metadata) {
            return plan_err!(
                "Cannot expire snapshots: GC is disabled (deleting files may corrupt other tables)"
            );
        }
        let property = |name: &str, default: i64| -> Result<i64> {
            metadata.properties.get(name).map_or(Ok(default), |value| {
                value.parse::<i64>().map_err(|_| {
                    DataFusionError::Plan(format!("Invalid Iceberg property {name}: {value}"))
                })
            })
        };
        let cutoff = self
            .older_than_ms
            .unwrap_or(self.now_ms.saturating_sub(property(
                "history.expire.max-snapshot-age-ms",
                DEFAULT_MAX_AGE_MS,
            )?));
        let min_count = i64::from(
            self.retain_last.unwrap_or(
                i32::try_from(property("history.expire.min-snapshots-to-keep", 1)?)
                    .map_err(|_| DataFusionError::Plan("Invalid minimum snapshot count".into()))?,
            ),
        );
        let max_ref_age = property("history.expire.max-ref-age-ms", i64::MAX)?;
        if min_count < 1 {
            return plan_err!("Number of snapshots to retain must be at least 1");
        }
        let snapshots: HashMap<_, _> = metadata
            .snapshots
            .iter()
            .map(|s| (s.snapshot_id, s))
            .collect();
        let mut refs = metadata.refs.clone();
        if let Some(id) = metadata.current_snapshot_id.filter(|id| *id != -1) {
            refs.entry("main".into()).or_insert(SnapshotReference {
                snapshot_id: id,
                retention: SnapshotRetention::Branch {
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            });
        }
        let mut removed_refs = vec![];
        refs.retain(|name, reference| {
            let age = match reference.retention {
                SnapshotRetention::Branch { max_ref_age_ms, .. }
                | SnapshotRetention::Tag { max_ref_age_ms } => {
                    max_ref_age_ms.unwrap_or(max_ref_age)
                }
            };
            let retain = name == "main"
                || snapshots
                    .get(&reference.snapshot_id)
                    .is_some_and(|s| self.now_ms.saturating_sub(s.timestamp_ms) <= age);
            if !retain {
                removed_refs.push(name.clone());
            }
            retain
        });
        let mut retained: HashSet<_> = refs.values().map(|r| r.snapshot_id).collect();
        // Protect current even if malformed metadata has an inconsistent main reference.
        retained.extend(metadata.current_snapshot_id.filter(|id| *id != -1));
        if let Some(id) = self.snapshot_ids.intersection(&retained).next() {
            return plan_err!(
                "Cannot expire {id}. Still referenced by refs or the current snapshot"
            );
        }
        let mut referenced = retained.clone();
        for reference in refs.values() {
            if let SnapshotRetention::Branch {
                min_snapshots_to_keep,
                max_snapshot_age_ms,
                ..
            } = reference.retention
            {
                let min = i64::from(min_snapshots_to_keep.unwrap_or(min_count as i32));
                let cutoff =
                    max_snapshot_age_ms.map_or(cutoff, |age| self.now_ms.saturating_sub(age));
                let mut id = Some(reference.snapshot_id);
                let mut seen = HashSet::new();
                let mut retaining = true;
                while let Some(snapshot) = id.and_then(|id| snapshots.get(&id)) {
                    if !seen.insert(snapshot.snapshot_id) {
                        return plan_err!("Cyclic Iceberg snapshot ancestry");
                    }
                    referenced.insert(snapshot.snapshot_id);
                    if retaining && (seen.len() as i64 <= min || snapshot.timestamp_ms >= cutoff) {
                        retained.insert(snapshot.snapshot_id);
                    } else {
                        retaining = false;
                    }
                    id = snapshot.parent_snapshot_id;
                }
            }
        }
        for snapshot in &metadata.snapshots {
            if !referenced.contains(&snapshot.snapshot_id) && snapshot.timestamp_ms >= cutoff {
                retained.insert(snapshot.snapshot_id);
            }
        }
        let expired = metadata
            .snapshots
            .iter()
            .filter(|s| {
                !retained.contains(&s.snapshot_id) || self.snapshot_ids.contains(&s.snapshot_id)
            })
            .map(|s| s.snapshot_id)
            .collect();
        Ok((expired, removed_refs))
    }
    // SPDX-SnippetEnd

    pub(crate) async fn prepare(
        &self,
        ctx: &TaskContext,
        store: &StoreContext,
        url: &Url,
        metadata: &TableMetadata,
    ) -> Result<PreparedExpiration> {
        let (expired, removed_refs) = self.select(metadata)?;
        // Validate every snapshot, including retained/staged branches, before publication.
        let candidates = inventory(store, url, metadata, Some(&expired)).await?;
        let mut external_stores = HashMap::new();
        for url in candidates
            .paths
            .keys()
            .filter_map(|file| file.external_store.as_deref())
        {
            if !external_stores.contains_key(url) {
                external_stores.insert(
                    url.clone(),
                    ctx.runtime_env().object_store_registry.get_store(url)?,
                );
            }
        }
        // Keep shared expired paths until fresh post-publication reachability is known.
        // Concurrent, disjoint expirations can remove their last other reference.
        let mut requirements: Vec<_> = metadata
            .refs
            .iter()
            .map(|(name, reference)| TableRequirement::RefSnapshotIdMatch {
                r#ref: name.clone(),
                snapshot_id: Some(reference.snapshot_id),
            })
            .collect();
        if !metadata.refs.contains_key("main") {
            requirements.push(TableRequirement::RefSnapshotIdMatch {
                r#ref: "main".into(),
                snapshot_id: metadata.current_snapshot_id.filter(|id| *id != -1),
            });
        }
        // REST cannot assert the absence of unseen refs or unchanged retention properties.
        // A concurrently added tag can therefore disappear with its expired snapshot, and
        // retention-only changes need not conflict. These guards are not a metadata CAS.
        // SPDX-SnippetBegin
        // SPDX-License-Identifier: Apache-2.0
        // SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/212aa894e919ff9fdf89160da4aadcbe6858ac01/core/src/main/java/org/apache/iceberg/TableMetadata.java#L1429-L1469
        let mut updates: Vec<_> = removed_refs
            .into_iter()
            .map(|ref_name| TableUpdate::RemoveSnapshotRef { ref_name })
            .collect();
        if !expired.is_empty() {
            updates.push(TableUpdate::RemoveSnapshots {
                snapshot_ids: expired.iter().copied().collect(),
            });
        }
        updates.extend(
            metadata
                .statistics
                .iter()
                .filter(|file| expired.contains(&file.snapshot_id))
                .map(|file| TableUpdate::RemoveStatistics {
                    snapshot_id: file.snapshot_id,
                }),
        );
        updates.extend(
            metadata
                .partition_statistics
                .iter()
                .filter(|file| expired.contains(&file.snapshot_id))
                .map(|file| TableUpdate::RemovePartitionStatistics {
                    snapshot_id: file.snapshot_id,
                }),
        );
        // SPDX-SnippetEnd

        if self.clean_metadata {
            requirements.push(TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: metadata.current_schema_id,
            });
            requirements.push(TableRequirement::DefaultSpecIdMatch {
                default_spec_id: metadata.default_spec_id,
            });
            let mut schemas: HashSet<_> = metadata
                .snapshots
                .iter()
                .filter(|s| !expired.contains(&s.snapshot_id))
                .filter_map(|s| s.schema_id)
                .collect();
            schemas.insert(metadata.current_schema_id);
            // Old snapshots without schema IDs may use any historical schema.
            if !metadata
                .snapshots
                .iter()
                .any(|s| !expired.contains(&s.snapshot_id) && s.schema_id.is_none())
            {
                let schema_ids: Vec<_> = metadata
                    .schemas
                    .iter()
                    .map(|s| s.schema_id())
                    .filter(|id| !schemas.contains(id))
                    .collect();
                if !schema_ids.is_empty() {
                    updates.push(TableUpdate::RemoveSchemas { schema_ids });
                }
            }
            let spec_ids: Vec<_> = metadata
                .partition_specs
                .iter()
                .map(|s| s.spec_id())
                .filter(|id| *id != metadata.default_spec_id && !candidates.specs.contains(id))
                .collect();
            if !spec_ids.is_empty() {
                updates.push(TableUpdate::RemovePartitionSpecs { spec_ids });
            }
        }
        Ok(PreparedExpiration {
            requirements,
            updates,
            expiration: Expiration {
                candidates,
                external_stores,
                concurrency: self.concurrency,
                table_uuid: metadata.table_uuid,
                location: metadata.location.clone(),
            },
        })
    }
}

pub(crate) fn checked_path(store: &StoreContext, table: &Url, raw: &str) -> Result<Path> {
    // Drive paths are not relative object keys, even when validating on Unix. Reject
    // until their identity with file URIs is supported on every platform.
    if raw.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
        && raw.as_bytes().get(1) == Some(&b':')
    {
        return plan_err!(
            "Iceberg garbage collection does not support Windows drive paths; use file URIs"
        );
    }
    if let Some(url) = crate::utils::parse_absolute_url(raw) {
        if url.scheme() != table.scheme()
            || url.host_str() != table.host_str()
            || url.port() != table.port()
            || if matches!(table.scheme(), "abfs" | "abfss")
                || (matches!(table.scheme(), "wasb" | "wasbs") && is_onelake_location(table))
            {
                url.username() != table.username()
            } else {
                !url.username().is_empty()
            }
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return plan_err!(
                "Iceberg garbage collection cannot access a path outside the table's object store: {raw}"
            );
        }
        return store.resolve_to_absolute_path(raw);
    } else if raw.contains("://") || raw.starts_with("//") {
        return plan_err!("Invalid Iceberg expiration path: {raw}");
    }
    if raw.is_empty() {
        return plan_err!("Empty Iceberg expiration path");
    }
    // Non-URI data paths and manifest paths have different reader normalization.
    // Refuse ambiguous identities rather than deleting an object a reader still uses.
    let key = if raw.starts_with('/') {
        raw.trim_start_matches('/').to_string()
    } else {
        format!("{}/{raw}", store.prefix_path)
    };
    let path = Path::parse(key).map_err(|error| DataFusionError::External(Box::new(error)))?;
    let data_path = store.resolve_to_absolute_path(raw)?;
    let (_, manifest_path) = store.resolve(raw)?;
    let manifest_path = if raw.starts_with('/') {
        manifest_path
    } else {
        Path::parse(format!("{}/{manifest_path}", store.prefix_path))
            .map_err(|error| DataFusionError::External(Box::new(error)))?
    };
    if path != data_path || path != manifest_path {
        return plan_err!(
            "Iceberg garbage collection does not support an ambiguous non-URI path: {raw}; use a URI with the reader's physical object identity"
        );
    }
    Ok(path)
}

/// Physical store identities for statistics files and authoritative metadata pointers.
fn external_metadata_store(table: &Url, location: &Url) -> Result<Option<Url>> {
    if location.scheme() == table.scheme() && location.authority() == table.authority() {
        if table.scheme() == "https"
            && is_onelake_location(table)
            && onelake_workspace(table)? != onelake_workspace(location)?
        {
            return plan_err!("Cannot establish a common OneLake workspace for Iceberg metadata");
        }
        return Ok(None);
    }
    // A OneLake workspace name and GUID can address the same statistics file
    // even when they appear in different ABFS authorities.
    if is_onelake_location(location) {
        return plan_err!("Cannot establish distinct OneLake stores for Iceberg metadata");
    }
    // Native bucket/container URIs in the same scheme have distinct physical namespaces.
    // Mixed schemes and endpoint aliases may refer to the same objects.
    if location.scheme() != table.scheme()
        || !matches!(
            table.scheme(),
            "s3" | "s3a" | "gs" | "abfs" | "abfss" | "memory"
        )
        || location.host_str().is_none()
        || location.port().is_some()
        || table.port().is_some()
        || location.password().is_some()
        || (!matches!(table.scheme(), "abfs" | "abfss") && !location.username().is_empty())
    {
        return plan_err!(
            "Cannot establish distinct object stores for Iceberg metadata at {location} and table at {table}"
        );
    }
    Ok(Some(location.join("/").map_err(|error| {
        DataFusionError::External(Box::new(error))
    })?))
}

pub(super) fn checked_metadata_path(store: &StoreContext, table: &Url, raw: &str) -> Result<Path> {
    if let Some(url) = crate::utils::parse_absolute_url(raw) {
        external_metadata_store(table, &url)?;
        checked_path(store, &url, raw)
    } else {
        checked_path(store, table, raw)
    }
}

pub(super) fn checked_metadata_pointer(
    store: &StoreContext,
    table: &Url,
    raw: &str,
) -> Result<Path> {
    let path = checked_metadata_path(store, table, raw)?;
    // Registered metadata uses bucket-relative keys and URL-encoded paths. The
    // reachability inventory treats relative paths as table-relative and URIs as
    // literal keys. Both must identify the same object before cleanup can proceed.
    if path != crate::table::metadata_loader::metadata_location_to_object_path(raw)? {
        return plan_err!("Ambiguous Iceberg metadata pointer for garbage collection: {raw}");
    }
    Ok(path)
}

impl Inventory {
    fn insert(
        &mut self,
        scope: &InventoryScope<'_>,
        store: &StoreContext,
        url: &Url,
        raw: &str,
        entry: InventoryEntry,
        max_paths: usize,
    ) -> Result<InventoryMetadata> {
        let file = scope.metadata_file(store, url, raw)?;
        self.record(file.path.clone().into(), entry, max_paths)?;
        Ok(file)
    }

    fn record(
        &mut self,
        path: FileLocation,
        entry: InventoryEntry,
        max_paths: usize,
    ) -> Result<()> {
        // A workspace name and GUID may address the same files. Check retained
        // references too, before deduplicating or discarding unselected entries.
        if let Some(workspace) = &self.workspace
            && !path.path.prefix_matches(workspace)
        {
            return plan_err!(
                "Cannot establish a common OneLake workspace for snapshot expiration"
            );
        }
        if self.paths.len() >= max_paths && !self.paths.contains_key(&path) {
            return plan_err!(
                "Iceberg garbage collection exceeds the coordinator inventory limit of {max_paths} physical paths"
            );
        }
        self.paths
            .entry(path)
            .and_modify(|existing| existing.selected |= entry.selected)
            .or_insert(entry);
        Ok(())
    }
}

/// Express OneLake references in the table listing's namespace. An HTTPS store
/// includes the decoded workspace in its keys, while ABFS and WASB bind it in the client.
pub(super) fn onelake_orphan_path(
    store: &StoreContext,
    table: &Url,
    file: &Url,
    raw: &str,
) -> Result<Option<Path>> {
    // HTTPS workspaces share an authority. A name and a GUID may identify the
    // same workspace, so different decoded segments cannot be treated as disjoint.
    if (table.scheme() != "https"
        && table.scheme() == file.scheme()
        && table.authority() == file.authority())
        || !is_onelake_location(table)
        || !is_onelake_location(file)
    {
        return Ok(None);
    }
    let table_host = table.host_str().unwrap_or_default();
    let file_host = file.host_str().unwrap_or_default();
    let workspace = onelake_workspace(table)?;
    if table.port().is_some()
        || file.port().is_some()
        || !(table_host.eq_ignore_ascii_case(file_host)
            || onelake_paired_host(table_host)
                .is_some_and(|host| host.eq_ignore_ascii_case(file_host)))
        || workspace != onelake_workspace(file)?
    {
        return plan_err!("Cannot establish a common OneLake workspace for orphan cleanup");
    }
    let path = checked_path(store, file, raw)?;
    let path = match (table.scheme() == "https", file.scheme() == "https") {
        (true, false) => Path::parse(format!("{workspace}/{path}"))?,
        (false, true) => {
            let prefix = Path::parse(workspace)?;
            let Some(parts) = path.prefix_match(&prefix) else {
                return plan_err!("Ambiguous OneLake workspace for orphan cleanup");
            };
            parts.collect()
        }
        _ => path,
    };
    Ok(Some(path))
}

pub(super) struct OrphanPrefixes<'a> {
    pub(super) same_store: &'a (dyn Fn(&str, &Url) -> bool + Send + Sync),
    pub(super) matches: &'a (dyn Fn(&str, &Url) -> bool + Send + Sync),
}

/// For orphan cleanup a referenced file's URI prefix is compared to the listing prefix.
pub(super) async fn referenced_table_paths(
    store: &StoreContext,
    url: &Url,
    metadata: &TableMetadata,
    prefixes: OrphanPrefixes<'_>,
) -> Result<(HashSet<Path>, HashSet<Path>)> {
    let inventory = scan_inventory(
        store,
        url,
        metadata,
        InventoryScope::Orphans(prefixes),
        MAX_PATHS,
    )
    .await?;
    let mut reachable = HashSet::new();
    let mut conflicts = HashSet::new();
    for file in inventory.paths.into_keys() {
        if file.external_store.is_some() {
            conflicts.insert(file.path);
        } else {
            reachable.insert(file.path);
        }
    }
    Ok((reachable, conflicts))
}

async fn inventory(
    store: &StoreContext,
    url: &Url,
    metadata: &TableMetadata,
    ids: Option<&HashSet<i64>>,
) -> Result<Inventory> {
    inventory_with_limit(store, url, metadata, ids, MAX_PATHS).await
}

async fn inventory_with_limit(
    store: &StoreContext,
    url: &Url,
    metadata: &TableMetadata,
    ids: Option<&HashSet<i64>>,
    max_paths: usize,
) -> Result<Inventory> {
    scan_inventory(
        store,
        url,
        metadata,
        InventoryScope::Expiration(ids),
        max_paths,
    )
    .await
}

enum InventoryScope<'a> {
    Expiration(Option<&'a HashSet<i64>>),
    Orphans(OrphanPrefixes<'a>),
}

struct InventoryMetadata {
    path: Path,
    // Configured aliases use the validated table key. OneLake can require a
    // different client and key to read the same object through its original URI.
    onelake_uri: Option<String>,
}

impl InventoryMetadata {
    async fn read(&self, store: &StoreContext) -> Result<Bytes> {
        let object = if let Some(raw) = &self.onelake_uri {
            let (storage, path) = store.resolve_object(raw)?;
            storage.get(&path).await?
        } else {
            store.base.get(&self.path).await?
        };
        Ok(object.bytes().await?)
    }
}

impl InventoryScope<'_> {
    fn metadata_file(
        &self,
        store: &StoreContext,
        table: &Url,
        raw: &str,
    ) -> Result<InventoryMetadata> {
        let path = if let Self::Orphans(prefixes) = self
            && let Some(url) = crate::utils::parse_absolute_url(raw)
        {
            if let Some(path) = onelake_orphan_path(store, table, &url, raw)? {
                return Ok(InventoryMetadata {
                    path,
                    onelake_uri: Some(raw.to_owned()),
                });
            }
            if !(prefixes.same_store)(raw, &url) {
                return plan_err!("Conflicting authorities/schemes for {raw}");
            }
            checked_path(store, &url, raw)?
        } else {
            checked_path(store, table, raw)?
        };
        Ok(InventoryMetadata {
            path,
            onelake_uri: None,
        })
    }

    fn location(
        &self,
        store: &StoreContext,
        table: &Url,
        raw: &str,
        statistics: bool,
    ) -> Result<FileLocation> {
        let Some(url) = crate::utils::parse_absolute_url(raw) else {
            return Ok(checked_path(store, table, raw)?.into());
        };
        let external_store = match self {
            Self::Orphans(prefixes) => {
                if let Some(path) = onelake_orphan_path(store, table, &url, raw)? {
                    return Ok(path.into());
                }
                (!(prefixes.matches)(raw, &url)).then(|| Box::new(url.clone()))
            }
            Self::Expiration(_) if statistics => {
                external_metadata_store(table, &url)?.map(Box::new)
            }
            Self::Expiration(_) => return Ok(checked_path(store, table, raw)?.into()),
        };
        let literal = checked_path(store, &url, raw)?;
        let path = if statistics {
            store.statistics_uri_path(&url, raw)?
        } else {
            literal
        };
        Ok(FileLocation {
            external_store,
            path,
        })
    }
}

async fn scan_inventory(
    store: &StoreContext,
    url: &Url,
    metadata: &TableMetadata,
    scope: InventoryScope<'_>,
    max_paths: usize,
) -> Result<Inventory> {
    if !metadata.encryption_keys.is_empty() {
        return plan_err!("Iceberg garbage collection does not support encrypted tables");
    }
    let mut result = Inventory::default();
    if matches!(scope, InventoryScope::Expiration(_))
        && url.scheme() == "https"
        && is_onelake_location(url)
    {
        result.workspace = Some(Path::parse(onelake_workspace(url)?)?);
    }
    let mut manifests = HashSet::new();
    let mut lists: HashMap<Path, HashSet<i32>> = HashMap::new();
    // Selected snapshots come first: cached manifests' live files are already selected
    // if any selected snapshot references them. Never cache decoded manifests.
    for selected in [true, false] {
        let is_selected = |id: i64| match &scope {
            InventoryScope::Expiration(Some(ids)) => ids.contains(&id),
            _ => true,
        };
        let mut lists_to_fetch = Vec::new();
        let mut queued_lists: HashSet<Path> = HashSet::new();
        let mut inline_manifests: Vec<&str> = Vec::new();
        for snapshot in metadata
            .snapshots
            .iter()
            .filter(|s| is_selected(s.snapshot_id) == selected)
        {
            if snapshot.key_id.is_some() {
                return plan_err!("Iceberg garbage collection requires unencrypted manifest lists");
            }
            match (&snapshot.manifests, snapshot.manifest_list.is_empty()) {
                (Some(paths), true) if matches!(&scope, InventoryScope::Orphans(_)) => {
                    inline_manifests.extend(paths.iter().map(String::as_str));
                }
                (None, false) => {
                    let file = result.insert(
                        &scope,
                        store,
                        url,
                        &snapshot.manifest_list,
                        InventoryEntry { kind: 4, selected },
                        max_paths,
                    )?;
                    if let Some(specs) = lists.get(&file.path) {
                        if !selected {
                            result.specs.extend(specs);
                        }
                        continue;
                    }
                    if queued_lists.insert(file.path.clone()) {
                        lists_to_fetch.push(file);
                    }
                }
                _ => return plan_err!("Invalid or unsupported inline Iceberg manifests"),
            }
        }

        let format_version = metadata.format_version;
        let list_futures = lists_to_fetch.into_iter().map(|file| async move {
            let bytes = file.read(store).await?;
            let list = ManifestList::parse_with_version(&bytes, format_version)
                .map_err(DataFusionError::Execution)?;
            Ok::<_, DataFusionError>((file.path, list))
        });
        // Consume each list before fetching more. Successive snapshots can share
        // most descriptors, so collecting all lists retains a quadratic history.
        let mut fetched_lists =
            stream::iter(list_futures).buffered(DEFAULT_MANIFEST_FETCH_CONCURRENCY);
        let mut manifests_to_fetch = Vec::new();
        while let Some((list_path, manifest_list)) = fetched_lists.try_next().await? {
            let mut specs = HashSet::new();
            for descriptor in manifest_list.into_entries() {
                if descriptor.key_metadata.is_some() {
                    return plan_err!(
                        "Iceberg garbage collection does not support encrypted manifests"
                    );
                }
                specs.insert(descriptor.partition_spec_id);
                let file = result.insert(
                    &scope,
                    store,
                    url,
                    &descriptor.manifest_path,
                    InventoryEntry { kind: 3, selected },
                    max_paths,
                )?;
                if manifests.insert(file.path.clone()) {
                    manifests_to_fetch.push(file);
                }
            }
            if !selected {
                result.specs.extend(&specs);
            }
            lists.insert(list_path, specs);
        }
        for manifest_path in inline_manifests {
            let file = result.insert(
                &scope,
                store,
                url,
                manifest_path,
                InventoryEntry { kind: 3, selected },
                max_paths,
            )?;
            if manifests.insert(file.path.clone()) {
                manifests_to_fetch.push(file);
            }
        }

        let manifest_futures = manifests_to_fetch.into_iter().map(|file| async move {
            let bytes = file.read(store).await?;
            Manifest::decode_inventory_entries(&bytes).map_err(DataFusionError::Execution)
        });
        let mut decoded_manifests =
            stream::iter(manifest_futures).buffered(DEFAULT_MANIFEST_FETCH_CONCURRENCY);

        while let Some(entries) = decoded_manifests.try_next().await? {
            for entry in entries {
                if entry.has_key_metadata {
                    return plan_err!(
                        "Iceberg garbage collection does not support encrypted files"
                    );
                }
                if matches!(
                    entry.status,
                    ManifestStatus::Added | ManifestStatus::Existing
                ) {
                    let kind = match entry.content {
                        DataContentType::Data => 0,
                        DataContentType::PositionDeletes => 1,
                        DataContentType::EqualityDeletes => 2,
                    };
                    // Deletion vectors share physical Puffin containers: offsets are not identities.
                    result.record(
                        scope.location(store, url, &entry.file_path, false)?,
                        InventoryEntry { kind, selected },
                        max_paths,
                    )?;
                }
            }
        }

        for (id, raw, encrypted) in metadata
            .statistics
            .iter()
            .map(|f| (f.snapshot_id, &f.statistics_path, f.key_metadata.is_some()))
            .chain(
                metadata
                    .partition_statistics
                    .iter()
                    .map(|f| (f.snapshot_id, &f.statistics_path, false)),
            )
            .filter(|(id, _, _)| is_selected(*id) == selected)
        {
            if encrypted {
                return plan_err!(
                    "Iceberg garbage collection does not support encrypted statistics for snapshot {id}"
                );
            }
            let file = scope.location(store, url, raw, true)?;
            result.record(file, InventoryEntry { kind: 5, selected }, max_paths)?;
        }
    }
    // Bound the global union before discarding unselected paths.
    result.paths.retain(|_, entry| entry.selected);
    Ok(result)
}

pub(crate) fn output(schema: SchemaRef, counts: [i64; 6]) -> Result<RecordBatch> {
    Ok(RecordBatch::try_new(
        schema,
        counts
            .into_iter()
            .map(|count| Arc::new(Int64Array::from(vec![count])) as _)
            .collect(),
    )?)
}

pub(super) fn same_table_location(left: &str, right: &str) -> bool {
    strip_trailing_slashes(left) == strip_trailing_slashes(right)
}

impl Expiration {
    /// Called only after confirmed publication, with freshly loaded authoritative metadata.
    pub(crate) async fn finish(
        self,
        ctx: &TaskContext,
        store: &StoreContext,
        url: &Url,
        current: Result<TableMetadata>,
        schema: SchemaRef,
    ) -> Result<RecordBatch> {
        let reachable = match current {
            Ok(metadata)
                if metadata.table_uuid == self.table_uuid
                    && same_table_location(&metadata.location, &self.location) =>
            {
                if !gc_enabled(&metadata) {
                    log::warn!(
                        "Snapshot expiration committed, but GC is disabled; preserving all candidate files"
                    );
                    return output(schema, [0; 6]);
                }
                inventory(store, url, &metadata, None).await
            }
            Ok(_) => plan_err!("Iceberg table UUID or location changed after expiration"),
            Err(error) => Err(error),
        };
        let reachable = match reachable {
            Ok(inventory) => inventory,
            Err(error) => {
                log::warn!(
                    "Snapshot expiration committed, but refresh failed; preserving all candidate files: {error}"
                );
                return output(schema, [0; 6]);
            }
        };
        for (url, original) in &self.external_stores {
            if !ctx
                .runtime_env()
                .object_store_registry
                .get_store(url)
                .is_ok_and(|fresh| Arc::ptr_eq(&fresh, original))
            {
                log::warn!(
                    "Snapshot expiration committed, but access to {url} changed; preserving all candidate files"
                );
                return output(schema, [0; 6]);
            }
        }
        let external_stores = &self.external_stores;
        let mut counts = [0; 6];
        let mut deletes = stream::iter(
            self.candidates
                .paths
                .into_iter()
                .filter(|(path, _)| !reachable.paths.contains_key(path)),
        )
        .map(|(file, entry)| async move {
            let base = match file.external_store.as_deref() {
                Some(url) => external_stores.get(url)?,
                None => &store.base,
            };
            let path = file.path;
            let kind = entry.kind;
            for attempt in 0..3 {
                match base.delete(&path).await {
                    Ok(()) => return Some(kind),
                    Err(object_store::Error::NotFound { .. }) => return Some(kind),
                    Err(error) if attempt == 2 => {
                        log::warn!("Snapshot expiration could not delete {path}: {error}")
                    }
                    Err(_) => {
                        tokio::time::sleep(std::time::Duration::from_millis(10 * (1 << attempt)))
                            .await
                    }
                }
            }
            None
        })
        .buffer_unordered(self.concurrency);
        while let Some(kind) = deletes.next().await {
            if let Some(kind) = kind {
                counts[kind] += 1;
            }
        }
        output(schema, counts)
    }
}
