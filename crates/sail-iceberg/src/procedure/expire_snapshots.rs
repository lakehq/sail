// SPDX-License-Identifier: Apache-2.0

//! Snapshot retention and physical reachability cleanup. No candidate is a staged artifact.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result, plan_err};
use datafusion::execution::TaskContext;
use futures::{StreamExt, stream};
use object_store::ObjectStoreExt;
use object_store::path::Path;
pub(super) use sail_common_datafusion::catalog::iceberg::strip_trailing_slashes;
use sail_common_datafusion::lakeprocedure::{LakeProcedureInvocation, LakeProcedureValue};
use url::Url;

use super::arguments::{optional_bool, optional_i32};
use crate::io::StoreContext;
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
            || if matches!(table.scheme(), "abfs" | "abfss") {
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
        return Ok(None);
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
    ) -> Result<Path> {
        let path = scope.metadata_path(store, url, raw)?;
        self.record(scope, store, path.clone().into(), entry, max_paths)?;
        Ok(path)
    }

    fn record(
        &mut self,
        scope: &InventoryScope<'_>,
        store: &StoreContext,
        file: FileLocation,
        entry: InventoryEntry,
        max_paths: usize,
    ) -> Result<()> {
        // The catalog already protects the table directory. Internal manifests
        // still need to be read, but only external references count toward the limit.
        if matches!(scope, InventoryScope::Catalog)
            && file.external_store.is_none()
            && file.path.prefix_matches(&store.prefix_path)
        {
            return Ok(());
        }
        if self.paths.len() >= max_paths && !self.paths.contains_key(&file) {
            return plan_err!(
                "Iceberg garbage collection exceeds the coordinator inventory limit of {max_paths} physical paths"
            );
        }
        self.paths
            .entry(file)
            .and_modify(|existing| existing.selected |= entry.selected)
            .or_insert(entry);
        Ok(())
    }
}

pub(super) struct OrphanPrefixes<'a> {
    pub(super) same_store: &'a (dyn Fn(&str, &Url) -> bool + Send + Sync),
    pub(super) matches: &'a (dyn Fn(&str, &Url) -> bool + Send + Sync),
}

/// Read-only inventory for the catalog's overlap check. Preserve the
/// authority of data files outside the table store for catalog alias matching.
pub(super) async fn catalog_snapshot_files(
    store: &StoreContext,
    table: &Url,
    metadata: &TableMetadata,
) -> Result<Vec<String>> {
    let inventory =
        scan_inventory(store, table, metadata, InventoryScope::Catalog, MAX_PATHS).await?;
    let mut files = Vec::new();
    for file in inventory.paths.into_keys() {
        let mut url = file
            .external_store
            .map(|url| *url)
            .unwrap_or_else(|| table.clone());
        url.set_query(None);
        url.set_fragment(None);
        // Catalog URLs decode percent escapes. Manifest keys contain literal
        // percent signs, including Hive partition escapes.
        let path = file.path.as_ref().replace('%', "%25");
        // URL parsing treats a backslash as a separator in file URLs.
        #[cfg(unix)]
        let path = if url.scheme() == "file" {
            path.replace('\\', "%5C")
        } else {
            path
        };
        url.set_path(&format!("/{path}"));
        files.push(url.to_string());
    }
    Ok(files)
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
    Catalog,
    Expiration(Option<&'a HashSet<i64>>),
    Orphans(OrphanPrefixes<'a>),
}

impl InventoryScope<'_> {
    fn metadata_path(&self, store: &StoreContext, table: &Url, raw: &str) -> Result<Path> {
        match self {
            Self::Catalog | Self::Expiration(_) => checked_path(store, table, raw),
            Self::Orphans(prefixes) => {
                let Some(url) = crate::utils::parse_absolute_url(raw) else {
                    return checked_path(store, table, raw);
                };
                if !(prefixes.same_store)(raw, &url) {
                    return plan_err!("Conflicting authorities/schemes for {raw}");
                }
                checked_path(store, &url, raw)
            }
        }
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
            // Only the catalog uses these paths as read references. Follow the
            // reader's literal Hadoop key semantics for '?' and '#' here, keeping
            // the stricter checks for expiration and orphan deletion.
            Self::Catalog => {
                let path = if statistics {
                    store.statistics_uri_path(&url, raw)?
                } else {
                    crate::io::literal_uri_path(&url, raw)?
                };
                let external_store = (url.scheme() != table.scheme()
                    || url.authority() != table.authority())
                .then(|| Box::new(url));
                return Ok(FileLocation {
                    external_store,
                    path,
                });
            }
            Self::Orphans(prefixes) => {
                (!(prefixes.matches)(raw, &url)).then(|| Box::new(url.clone()))
            }
            Self::Expiration(_) if statistics => {
                external_metadata_store(table, &url)?.map(Box::new)
            }
            Self::Expiration(_) => {
                return Ok(checked_path(store, table, raw)?.into());
            }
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
    let mut manifests = HashSet::new();
    let mut lists: HashMap<Path, HashSet<i32>> = HashMap::new();
    // Selected snapshots come first: cached manifests' live files are already selected
    // if any selected snapshot references them. Never cache decoded manifests.
    for selected in [true, false] {
        let is_selected = |id: i64| match &scope {
            InventoryScope::Expiration(Some(ids)) => ids.contains(&id),
            _ => true,
        };
        for snapshot in metadata
            .snapshots
            .iter()
            .filter(|s| is_selected(s.snapshot_id) == selected)
        {
            let mut specs = HashSet::new();
            if snapshot.key_id.is_some() {
                return plan_err!("Iceberg garbage collection requires unencrypted manifest lists");
            }
            let (list_path, manifest_list) =
                match (&snapshot.manifests, snapshot.manifest_list.is_empty()) {
                    (Some(_), true)
                        if matches!(
                            &scope,
                            InventoryScope::Orphans(_) | InventoryScope::Catalog
                        ) =>
                    {
                        (None, None)
                    }
                    (None, false) => {
                        let path = result.insert(
                            &scope,
                            store,
                            url,
                            &snapshot.manifest_list,
                            InventoryEntry { kind: 4, selected },
                            max_paths,
                        )?;
                        if let Some(specs) = lists.get(&path) {
                            if !selected {
                                result.specs.extend(specs);
                            }
                            continue;
                        }
                        let bytes = store.base.get(&path).await?.bytes().await?;
                        let list =
                            ManifestList::parse_with_version(&bytes, metadata.format_version)
                                .map_err(DataFusionError::Execution)?;
                        (Some(path), Some(list))
                    }
                    _ => return plan_err!("Invalid or unsupported inline Iceberg manifests"),
                };
            let descriptors = manifest_list
                .iter()
                .flat_map(|list| list.entries())
                .map(|d| {
                    (
                        d.manifest_path.as_str(),
                        Some(d.partition_spec_id),
                        d.key_metadata.is_some(),
                    )
                })
                .chain(
                    snapshot
                        .manifests
                        .iter()
                        .take(usize::from(manifest_list.is_none()))
                        .flatten()
                        .map(|path| (path.as_str(), None, false)),
                );
            for (manifest_path, spec_id, encrypted) in descriptors {
                if encrypted {
                    return plan_err!(
                        "Iceberg garbage collection does not support encrypted manifests"
                    );
                }
                specs.extend(spec_id);
                let path = result.insert(
                    &scope,
                    store,
                    url,
                    manifest_path,
                    InventoryEntry { kind: 3, selected },
                    max_paths,
                )?;
                // Catalog scans can visit more internal paths than the inventory
                // limit. Bound both caches and keep reading uncached metadata.
                let seen = if manifests.len() < max_paths {
                    !manifests.insert(path.clone())
                } else {
                    manifests.contains(&path)
                };
                if seen {
                    continue;
                }
                let bytes = store.base.get(&path).await?.bytes().await?;
                let manifest = Manifest::parse_avro(&bytes).map_err(DataFusionError::Execution)?;
                for entry in manifest.entries() {
                    if entry.data_file.key_metadata.is_some() {
                        return plan_err!(
                            "Iceberg garbage collection does not support encrypted files"
                        );
                    }
                    if matches!(
                        entry.status,
                        ManifestStatus::Added | ManifestStatus::Existing
                    ) {
                        let kind = match entry.data_file.content {
                            DataContentType::Data => 0,
                            DataContentType::PositionDeletes => 1,
                            DataContentType::EqualityDeletes => 2,
                        };
                        // Deletion vectors share physical Puffin containers: offsets are not identities.
                        result.record(
                            &scope,
                            store,
                            scope.location(store, url, &entry.data_file.file_path, false)?,
                            InventoryEntry { kind, selected },
                            max_paths,
                        )?;
                    }
                }
            }
            if !selected {
                result.specs.extend(&specs);
            }
            if let Some(path) = list_path
                && lists.len() < max_paths
            {
                lists.insert(path, specs);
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
            result.record(
                &scope,
                store,
                file,
                InventoryEntry { kind: 5, selected },
                max_paths,
            )?;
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
