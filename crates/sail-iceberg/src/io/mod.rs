// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::execution::object_store::{ObjectStoreRegistry, ObjectStoreUrl};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjectPath;
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::catalog::{canonical_storage_scheme, onelake_paired_host};
use sail_object_store::azure::is_onelake_url;
use sail_object_store::onelake_workspace;
use tokio::runtime::TryCurrentError;
use url::Url;

use crate::spec::delete_index::{DeleteFileIndex, DeleteFileRef};
use crate::spec::{
    FormatVersion, Manifest, ManifestContentType, ManifestEntry, ManifestList, ManifestMetadata,
    ManifestStatus, PartitionSpec,
};
use crate::table::cache::{CacheLookup, IcebergCacheContext};

pub(crate) const DEFAULT_MANIFEST_FETCH_CONCURRENCY: usize = 16;

pub(crate) mod deletion_vector;
pub(crate) mod puffin;
#[cfg(test)]
pub(crate) mod test_store;

#[derive(Clone)]
pub struct StoreContext {
    pub base: Arc<dyn object_store::ObjectStore>,
    pub prefixed: Arc<dyn object_store::ObjectStore>,
    pub prefix_path: ObjectPath,
    pub runtime: Option<RuntimeHandle>,
    pub(crate) cache: Option<Arc<IcebergCacheContext>>,
    table_url: Url,
    registry: Option<Arc<dyn ObjectStoreRegistry>>,
}

impl StoreContext {
    pub fn new(
        base: Arc<dyn object_store::ObjectStore>,
        table_url: &Url,
    ) -> Result<Self, DataFusionError> {
        let base_path = crate::utils::url_to_object_path(table_url)?;
        let prefixed: Arc<dyn object_store::ObjectStore> = Arc::new(
            object_store::prefix::PrefixStore::new(base.clone(), base_path.clone()),
        );
        Ok(Self {
            base,
            prefixed,
            prefix_path: base_path,
            runtime: None,
            cache: None,
            table_url: table_url.clone(),
            registry: None,
        })
    }

    pub fn with_runtime(mut self, runtime: Option<RuntimeHandle>) -> Self {
        self.runtime = runtime;
        self
    }

    pub fn with_registry(mut self, registry: Arc<dyn ObjectStoreRegistry>) -> Self {
        self.registry = Some(registry);
        self
    }

    pub(crate) fn with_cache(mut self, cache: Option<Arc<IcebergCacheContext>>) -> Self {
        self.cache = cache;
        self
    }

    pub(crate) fn with_session_cache(self, session: &dyn Session, table_url: &Url) -> Self {
        self.with_registry(Arc::clone(&session.runtime_env().object_store_registry))
            .with_cache(IcebergCacheContext::from_session(session, table_url))
    }

    pub(crate) fn with_task_cache(self, context: &TaskContext, table_url: &Url) -> Self {
        self.with_registry(Arc::clone(&context.runtime_env().object_store_registry))
            .with_cache(IcebergCacheContext::from_task_context(context, table_url))
    }

    pub fn runtime_handle(&self) -> Result<RuntimeHandle, TryCurrentError> {
        match &self.runtime {
            Some(runtime) => Ok(runtime.clone()),
            None => RuntimeHandle::try_current(),
        }
    }

    pub fn resolve<'a>(
        &'a self,
        raw: &str,
    ) -> Result<(&'a Arc<dyn object_store::ObjectStore>, ObjectPath), DataFusionError> {
        if crate::utils::parse_absolute_url(raw).is_some() {
            return Ok((&self.base, self.resolve_to_absolute_path(raw)?));
        }
        if raw.starts_with(object_store::path::DELIMITER) {
            let no_leading = raw.trim_prefix('/');
            return Ok((&self.base, ObjectPath::from(no_leading)));
        }
        Ok((
            &self.prefixed,
            ObjectPath::parse(raw).map_err(|e| DataFusionError::External(Box::new(e)))?,
        ))
    }

    /// Route absolute locations to their own store when the registry is available.
    pub fn resolve_object(
        &self,
        raw: &str,
    ) -> Result<(Arc<dyn object_store::ObjectStore>, ObjectPath), DataFusionError> {
        if let Some(url) = crate::utils::parse_absolute_url(raw) {
            let path = literal_uri_path(&url, raw)?;
            if let Some(registry) = &self.registry
                && use_file_store(&self.table_url, &url)
            {
                let store = registry
                    .get_store(&url)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                return Ok((store, path));
            }
            return Ok((Arc::clone(&self.base), path));
        }
        let (store, path) = self.resolve(raw)?;
        Ok((Arc::clone(store), path))
    }

    /// Scope the cache to the store selected by `resolve_object`.
    pub(crate) fn cache_for(&self, raw: &str) -> Option<Arc<IcebergCacheContext>> {
        let cache = self.cache.as_ref()?;
        if self.registry.is_some()
            && let Some(url) = crate::utils::parse_absolute_url(raw)
            && use_file_store(&self.table_url, &url)
        {
            return cache.for_store_url(&url);
        }
        Some(Arc::clone(cache))
    }

    /// Resolve a statistics file as a URI, including a metadata directory on another store.
    pub(crate) fn statistics_object(
        &self,
        ctx: &datafusion::execution::TaskContext,
        location: &str,
    ) -> Result<(Arc<dyn object_store::ObjectStore>, ObjectPath), DataFusionError> {
        self.statistics_object_with_runtime(ctx.runtime_env().as_ref(), location)
    }

    /// Resolve a statistics file for a planning session.
    pub(crate) fn statistics_object_for_session(
        &self,
        session: &dyn Session,
        location: &str,
    ) -> Result<(Arc<dyn object_store::ObjectStore>, ObjectPath), DataFusionError> {
        self.statistics_object_with_runtime(session.runtime_env().as_ref(), location)
    }

    fn statistics_object_with_runtime(
        &self,
        runtime: &datafusion::execution::runtime_env::RuntimeEnv,
        location: &str,
    ) -> Result<(Arc<dyn object_store::ObjectStore>, ObjectPath), DataFusionError> {
        if let Some(url) = crate::utils::parse_absolute_url(location) {
            let store = runtime.object_store_registry.get_store(&url)?;
            let path = self.statistics_uri_path(&url, location)?;
            Ok((store, path))
        } else {
            let (store, path) = self.resolve(location)?;
            Ok((store.clone(), path))
        }
    }

    pub(crate) fn statistics_uri_path(
        &self,
        url: &Url,
        location: &str,
    ) -> Result<ObjectPath, DataFusionError> {
        if url.scheme() == "file" {
            let file = url.to_file_path().map_err(|()| {
                DataFusionError::Plan(format!("Invalid statistics file URI {url}"))
            })?;
            Ok(ObjectPath::from_absolute_path(file)?)
        } else {
            self.resolve_to_absolute_path(location)
        }
    }

    pub fn resolve_to_absolute_path(&self, raw_path: &str) -> Result<ObjectPath, DataFusionError> {
        if let Some(url) = crate::utils::parse_absolute_url(raw_path) {
            return literal_uri_path(&url, raw_path);
        }

        if raw_path.starts_with(object_store::path::DELIMITER) {
            let no_leading = raw_path.trim_prefix('/');
            return Ok(ObjectPath::from(no_leading));
        }

        let mut full = self.prefix_path.clone();
        for comp in raw_path.split('/').filter(|s| !s.is_empty()) {
            full = full.join(comp);
        }
        Ok(full)
    }
}

pub(crate) fn is_onelake_location(url: &Url) -> bool {
    matches!(url.scheme(), "abfs" | "abfss" | "wasb" | "wasbs" | "https") && is_onelake_url(url)
}

/// Translate a OneLake key into the other client's namespace only when
/// both URLs identify the same workspace on matching DFS or Blob hosts.
pub(crate) fn onelake_path_in_store(
    table: &Url,
    file: &Url,
    path: ObjectPath,
) -> Result<Option<ObjectPath>, DataFusionError> {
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
        return Ok(None);
    }
    let path = match (table.scheme() == "https", file.scheme() == "https") {
        (true, false) => ObjectPath::parse(format!("{workspace}/{path}"))?,
        (false, true) => {
            let prefix = ObjectPath::parse(workspace)?;
            let Some(parts) = path.prefix_match(&prefix) else {
                return datafusion::common::plan_err!("Ambiguous OneLake workspace in object path");
            };
            parts.collect()
        }
        _ => path,
    };
    Ok(Some(path))
}

/// The registry can create a generic HTTP client for any origin. Only switch
/// HTTP origins for URLs handled by the OneLake storage client.
pub(crate) fn allow_http_store_redirect(table: &Url, target: &Url) -> bool {
    if !matches!(target.scheme(), "http" | "https")
        || (table.scheme() == target.scheme() && table.authority() == target.authority())
    {
        return true;
    }
    [table, target].into_iter().all(|url| {
        is_onelake_location(url)
            && url.password().is_none()
            && (url.scheme() != "https" || url.username().is_empty())
            && onelake_workspace(url).is_ok()
    })
}

/// Cross-authority files need their own store. OneLake also mixes workspace-bound
/// Azure URIs and host-bound HTTPS URIs. Keep unrelated scheme mismatches on the
/// table store for proxies and `equal_schemes` aliases.
fn use_file_store(table: &Url, file: &Url) -> bool {
    if !allow_http_store_redirect(table, file) {
        return false;
    }
    let table_scheme = canonical_storage_scheme(table.scheme());
    let file_scheme = canonical_storage_scheme(file.scheme());
    if table_scheme == file_scheme {
        return table.authority() != file.authority();
    }
    is_onelake_location(table) && is_onelake_location(file)
}

pub(crate) fn object_store_url_for_path(
    table_url: &Url,
    path: &str,
) -> Result<(Url, ObjectStoreUrl), DataFusionError> {
    let store_url = crate::utils::parse_absolute_url(path)
        .filter(|url| use_file_store(table_url, url))
        .unwrap_or_else(|| table_url.clone());
    let osu = ObjectStoreUrl::parse(&store_url[..url::Position::BeforePath])?;
    Ok((store_url, osu))
}

/// Normalize local dot segments without interpreting Hadoop filename characters as URL syntax.
pub(crate) fn literal_file_url(raw_path: &str) -> Result<Url, DataFusionError> {
    let escaped = raw_path
        .replace('%', "%25")
        .replace('#', "%23")
        .replace('?', "%3F");
    #[cfg(unix)]
    let escaped = escaped.replace('\\', "%5C");
    Url::parse(&escaped).map_err(|error| DataFusionError::Plan(error.to_string()))
}

/// Convert a listed key back to a Hadoop path. Only the OneLake HTTPS
/// workspace is decoded by the store. Keep the rest of the key literal.
pub(crate) fn listed_file_uri(url: &Url, path: &ObjectPath) -> Result<String, DataFusionError> {
    let authority = &url[..url::Position::BeforePath];
    if url.scheme() == "https" && is_onelake_location(url) {
        let workspace = onelake_workspace(url)?;
        let Some(suffix) = path
            .as_ref()
            .strip_prefix(&workspace)
            .filter(|suffix| suffix.is_empty() || suffix.starts_with('/'))
        else {
            return datafusion::common::plan_err!("OneLake listing outside the source workspace");
        };
        let raw = url
            .path()
            .trim_start_matches('/')
            .split('/')
            .next()
            .unwrap_or_default();
        return Ok(format!("{authority}/{raw}{suffix}"));
    }
    Ok(format!("{authority}/{path}"))
}

pub(crate) fn literal_uri_path(url: &Url, raw_path: &str) -> Result<ObjectPath, DataFusionError> {
    // Hadoop Path strings in manifests contain literal object keys, including
    // spaces and Hive percent escapes. URL parsing would re-encode them.
    if let Some((_, rest)) = raw_path.split_once(':') {
        let path = match rest.strip_prefix("//") {
            Some(authority_path) => authority_path.split_once('/').map(|(_, path)| path),
            None => rest.strip_prefix('/'),
        };
        if let Some(path) = path {
            #[cfg(windows)]
            if url.scheme() == "file" {
                let path = literal_file_url(raw_path)?
                    .to_file_path()
                    .map_err(|_| DataFusionError::Plan(format!("Invalid file path: {raw_path}")))?;
                return Ok(ObjectPath::from_absolute_path(path)?);
            }
            if url.scheme() == "file"
                && (path.contains("//") || path.split('/').any(|part| matches!(part, "." | "..")))
            {
                let path = literal_file_url(raw_path)?
                    .path()
                    .split('/')
                    .filter(|segment| !segment.is_empty())
                    .collect::<Vec<_>>()
                    .join("/");
                return Ok(ObjectPath::from_url_path(path)?);
            }
            return sail_object_store::parse_iceberg_object_path(url, path);
        }
    }
    crate::utils::url_to_object_path(url)
}

/// Cumulative input consumed by manifest and manifest-list reads during one preparation.
pub(crate) struct ManifestReadBudget {
    remaining: std::sync::Mutex<(u64, usize)>,
}

impl ManifestReadBudget {
    pub(crate) fn new(bytes: u64, entries: usize) -> Self {
        Self {
            remaining: std::sync::Mutex::new((bytes, entries)),
        }
    }

    pub(crate) fn consume_bytes(&self, bytes: u64) -> Result<(), DataFusionError> {
        let mut guard = self
            .remaining
            .lock()
            .map_err(|_| DataFusionError::Internal("Poisoned manifest budget mutex".into()))?;
        guard.0 = guard.0.checked_sub(bytes).ok_or_else(|| {
            DataFusionError::Execution("Manifest input byte limit exceeded".into())
        })?;
        Ok(())
    }

    pub(crate) fn remaining_entries(&self) -> Result<usize, DataFusionError> {
        let guard = self
            .remaining
            .lock()
            .map_err(|_| DataFusionError::Internal("Poisoned manifest budget mutex".into()))?;
        Ok(guard.1)
    }

    pub(crate) async fn read_bytes(
        &self,
        store: &StoreContext,
        path: &str,
    ) -> Result<bytes::Bytes, DataFusionError> {
        let (storage, object) = store.resolve_object(path)?;
        let result = storage.get(&object).await?;
        // Check the size from this GET before buffering its payload. Manifest descriptors
        // in the table may contain stale or incorrect lengths.
        self.consume_bytes(result.meta.size)?;
        Ok(result.bytes().await?)
    }

    pub(crate) async fn read_manifest<T>(
        &self,
        store: &StoreContext,
        path: &str,
        decode: impl Fn(ManifestEntry, &apache_avro::types::Value) -> Result<T, String>,
    ) -> Result<(ManifestMetadata, Vec<T>, usize), DataFusionError> {
        let bytes = self.read_bytes(store, path).await?;
        let entry_limit = self.remaining_entries()?;
        let (header, entries) =
            Manifest::decode_avro_entries_with_limit(&bytes, entry_limit, |entry, value, _| {
                decode(entry, value)
            })
            .map_err(DataFusionError::Execution)?;
        self.consume_entries(entries.len())?;
        Ok((header, entries, bytes.len()))
    }

    pub(crate) fn consume_entries(&self, count: usize) -> Result<(), DataFusionError> {
        let mut guard = self
            .remaining
            .lock()
            .map_err(|_| DataFusionError::Internal("Poisoned manifest budget mutex".into()))?;
        guard.1 = guard
            .1
            .checked_sub(count)
            .ok_or_else(|| DataFusionError::Execution("Manifest entry limit exceeded".into()))?;
        Ok(())
    }
}

/// Read a snapshot's manifest list, including v1 snapshots that embed paths directly.
pub(crate) async fn load_snapshot_manifest_list(
    store: &StoreContext,
    snapshot: &crate::spec::Snapshot,
) -> Result<ManifestList, DataFusionError> {
    if let Some(cache) = store.cache_for(snapshot.manifest_list())
        && !snapshot.manifest_list().is_empty()
    {
        let abs_path = store.resolve_to_absolute_path(snapshot.manifest_list())?;
        return match cache.lookup_manifest_list(&abs_path, snapshot.snapshot_id()) {
            CacheLookup::Hit(list) => Ok(Arc::unwrap_or_clone(list)),
            CacheLookup::Miss(guard) => {
                let list = Arc::new(
                    load_snapshot_manifest_list_with_budget(
                        store,
                        snapshot,
                        &ManifestReadBudget::new(u64::MAX, usize::MAX),
                    )
                    .await?,
                );
                cache.store_manifest_list(guard, Arc::clone(&list));
                Ok(Arc::unwrap_or_clone(list))
            }
        };
    }
    load_snapshot_manifest_list_with_budget(
        store,
        snapshot,
        &ManifestReadBudget::new(u64::MAX, usize::MAX),
    )
    .await
}

pub(crate) async fn load_snapshot_manifest_list_with_budget(
    store: &StoreContext,
    snapshot: &crate::spec::Snapshot,
    budget: &ManifestReadBudget,
) -> Result<ManifestList, DataFusionError> {
    if !snapshot.manifest_list().is_empty() {
        let bytes = budget.read_bytes(store, snapshot.manifest_list()).await?;
        let entry_limit = budget.remaining_entries()?;
        let list = ManifestList::parse_with_limit(&bytes, entry_limit)
            .map_err(DataFusionError::Execution)?;
        budget.consume_entries(list.entries().len())?;
        return Ok(list);
    }
    let paths = snapshot.manifests().ok_or_else(|| {
        DataFusionError::Execution(format!(
            "Snapshot {} has no manifests",
            snapshot.snapshot_id
        ))
    })?;
    budget.consume_entries(paths.len())?;
    let snapshot_id = snapshot.snapshot_id;
    let manifest_futures: Vec<_> = paths
        .iter()
        .cloned()
        .map(|path| async move {
            let (header, entries, length) = budget
                .read_manifest(store, &path, |entry, _| Ok(entry))
                .await?;
            // ADDED and DELETED entries identify the snapshot that wrote the manifest.
            let writer_id = entries
                .iter()
                .find(|e| e.status != ManifestStatus::Existing)
                .and_then(|e| e.snapshot_id)
                .unwrap_or(snapshot_id);
            let mut writer = crate::spec::ManifestWriter::new(Some(writer_id), None, header);
            for entry in entries {
                writer.add_entry(entry);
            }
            let mut descriptor = writer
                .into_manifest_file(path, 0, writer_id)
                .map_err(DataFusionError::Execution)?;
            descriptor.manifest_length = length as i64;
            Ok::<_, DataFusionError>(descriptor)
        })
        .collect();
    let manifests: Vec<_> = stream::iter(manifest_futures)
        .buffered(DEFAULT_MANIFEST_FETCH_CONCURRENCY)
        .try_collect()
        .await?;
    Ok(ManifestList::new(manifests))
}

pub async fn load_manifest_list(
    store_ctx: &StoreContext,
    manifest_list_str: &str,
) -> Result<ManifestList, DataFusionError> {
    load_manifest_list_with_version(store_ctx, manifest_list_str, FormatVersion::V3).await
}

pub async fn load_manifest_list_with_version(
    store_ctx: &StoreContext,
    manifest_list_str: &str,
    format_version: FormatVersion,
) -> Result<ManifestList, DataFusionError> {
    let (store_ref, path) = store_ctx.resolve_object(manifest_list_str)?;
    let bytes = store_ref
        .get(&path)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .bytes()
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    ManifestList::parse_with_version(&bytes, format_version).map_err(DataFusionError::Execution)
}

pub async fn load_manifest(
    store_ctx: &StoreContext,
    manifest_path_str: &str,
) -> Result<Manifest, DataFusionError> {
    load_manifest_cached(store_ctx, manifest_path_str)
        .await
        .map(Arc::unwrap_or_clone)
}

pub(crate) async fn load_manifest_cached(
    store_ctx: &StoreContext,
    manifest_path_str: &str,
) -> Result<Arc<Manifest>, DataFusionError> {
    if let Some(cache) = store_ctx.cache_for(manifest_path_str) {
        let abs_path = store_ctx.resolve_to_absolute_path(manifest_path_str)?;
        return match cache.lookup_manifest(&abs_path) {
            CacheLookup::Hit(manifest) => Ok(manifest),
            CacheLookup::Miss(guard) => {
                let manifest =
                    Arc::new(load_manifest_uncached(store_ctx, manifest_path_str).await?);
                cache.store_manifest(guard, Arc::clone(&manifest));
                Ok(manifest)
            }
        };
    }
    Ok(Arc::new(
        load_manifest_uncached(store_ctx, manifest_path_str).await?,
    ))
}

async fn load_manifest_uncached(
    store_ctx: &StoreContext,
    manifest_path_str: &str,
) -> Result<Manifest, DataFusionError> {
    let (store_ref, path) = store_ctx.resolve_object(manifest_path_str)?;
    let bytes = store_ref
        .get(&path)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .bytes()
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    Manifest::parse_avro(&bytes).map_err(DataFusionError::Execution)
}

/// Build a [`DeleteFileIndex`] scoped to the current snapshot.
pub(crate) async fn load_delete_file_index(
    partition_specs: &[PartitionSpec],
    format_version: FormatVersion,
    store_ctx: &StoreContext,
    manifest_list: &ManifestList,
    concurrency: usize,
) -> datafusion_common::Result<DeleteFileIndex> {
    let delete_manifests: Vec<_> = manifest_list
        .entries()
        .iter()
        .filter(|mf| mf.content == ManifestContentType::Deletes)
        .cloned()
        .collect();
    if delete_manifests.is_empty() {
        return Ok(DeleteFileIndex::new());
    }

    let spec_map: std::collections::HashMap<i32, PartitionSpec> = partition_specs
        .iter()
        .map(|s| (s.spec_id(), s.clone()))
        .collect();

    let mut manifest_stream = stream::iter(delete_manifests)
        .map(|manifest_file| async move {
            let manifest =
                load_manifest_cached(store_ctx, manifest_file.manifest_path.as_str()).await?;
            Ok::<_, DataFusionError>((manifest_file, manifest))
        })
        .buffered(concurrency.max(1));

    let mut index = DeleteFileIndex::new();
    while let Some((manifest_file, manifest)) = manifest_stream.try_next().await? {
        let partition_spec_id = manifest_file.partition_spec_id;
        let is_unpartitioned = spec_map
            .get(&partition_spec_id)
            .map(|s| s.is_unpartitioned())
            .unwrap_or(false);
        let parent_seq = manifest_file.sequence_number;

        for entry_ref in manifest.entries().iter() {
            let entry = entry_ref.as_ref();
            if !matches!(
                entry.status,
                ManifestStatus::Added | ManifestStatus::Existing
            ) {
                continue;
            }
            let mut df = entry.data_file.clone();
            df.partition_spec_id = partition_spec_id;
            let seq = entry.sequence_number.unwrap_or(parent_seq);
            let file_ref = DeleteFileRef {
                data_file: df,
                data_sequence_number: seq,
                partition_spec_id,
                is_unpartitioned_spec: is_unpartitioned,
            };
            if file_ref.is_deletion_vector() && format_version != FormatVersion::V3 {
                return datafusion_common::plan_err!(
                    "Iceberg deletion vectors require format-version 3"
                );
            }
            index.insert(file_ref).map_err(|e| {
                datafusion::common::DataFusionError::Plan(format!(
                    "failed to index Iceberg delete file: {e}"
                ))
            })?;
        }
    }
    Ok(index)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listed_onelake_paths_round_trip_workspace_and_hive_escapes()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        for (raw, decoded) in [("A%2520B", "A%20B"), ("A%20B", "A B"), ("A%23B", "A#B")] {
            let source = Url::parse(&format!(
                "https://onelake.blob.fabric.microsoft.com/{raw}/lake/src"
            ))?;
            let key = ObjectPath::parse(format!("{decoded}/lake/src/p=a%2Fb/data.parquet"))?;
            let file = listed_file_uri(&source, &key)?;
            assert_eq!(file, format!("{source}/p=a%2Fb/data.parquet"));
            assert_eq!(literal_uri_path(&Url::parse(&file)?, &file)?, key);
            let sibling = ObjectPath::parse(format!("{decoded}2/lake/src/data.parquet"))?;
            assert!(listed_file_uri(&source, &sibling).is_err());
        }
        Ok(())
    }

    #[test]
    fn local_normalization_preserves_literal_hadoop_names()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        for file in [
            "part#1.parquet",
            "part?2.parquet",
            "part%23 3.parquet",
            #[cfg(unix)]
            r"part\name.avro",
        ] {
            for directory in ["C:/table/", "C:/table//", "C:/table/./tmp/../"] {
                let raw = format!("file:///{directory}{file}");
                let path = literal_uri_path(&Url::parse(&raw)?, &raw)?;
                assert_eq!(path.as_ref(), format!("C:/table/{file}"));
            }
        }
        Ok(())
    }

    #[test]
    fn object_store_url_for_path_routes_same_scheme_cross_authority()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let table_url = Url::parse(
            "abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/t",
        )?;
        let guid_file = "abfss://11111111-2222-3333-4444-555555555555@onelake.dfs.fabric.microsoft.com/lh-guid/data/part-0.parquet";
        let (_, osu) = object_store_url_for_path(&table_url, guid_file)?;
        assert_eq!(
            osu.as_str(),
            "abfss://11111111-2222-3333-4444-555555555555@onelake.dfs.fabric.microsoft.com/"
        );

        let same_auth = "abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/t/data/part-1.parquet";
        let (_, osu_same) = object_store_url_for_path(&table_url, same_auth)?;
        assert_eq!(
            osu_same.as_str(),
            "abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com/"
        );

        // Unrelated scheme mismatches keep the table's store.
        for path in [
            "file:///tmp/part-0.parquet",
            "https://example.org/t/part-0.parquet",
            "wasbs://other@account.blob.core.windows.net/t/part-0.parquet",
            "s3://onelake.blob.fabric.microsoft.com/t/part-0.parquet",
        ] {
            let (store, osu_mismatch) = object_store_url_for_path(&table_url, path)?;
            assert_eq!(store, table_url);
            assert_eq!(osu_mismatch, osu_same);
        }
        Ok(())
    }

    #[test]
    fn http_files_keep_the_table_store_and_cache_scope()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use datafusion::execution::object_store::DefaultObjectStoreRegistry;
        use object_store::memory::InMemory;

        use crate::table::cache::IcebergMetadataCache;

        let onelake = "https://onelake.dfs.fabric.microsoft.com";
        for (base, origin) in [
            ("http://warehouse.test", "http://archive.test"),
            ("https://warehouse.test", "https://warehouse.test"),
            ("https://warehouse.test", "https://warehouse.test:8443"),
            ("https://warehouse.test", onelake),
            (onelake, "https://archive.test"),
        ] {
            let table = Url::parse(&format!("{base}/ws/table/"))?;
            let file = format!("{origin}/ws/table/metadata/m.avro");
            let (store_url, osu) = object_store_url_for_path(&table, &file)?;
            assert_eq!(store_url, table);
            assert_eq!(osu.as_str(), format!("{base}/"));

            let cache = Arc::new(IcebergMetadataCache::new(Some(60), Some(1024)));
            let ctx = StoreContext::new(Arc::new(InMemory::new()), &table)?
                .with_registry(Arc::new(DefaultObjectStoreRegistry::new()))
                .with_cache(IcebergCacheContext::for_test(cache, &table));
            let (store, path) = ctx.resolve_object(&file)?;
            assert!(Arc::ptr_eq(&store, &ctx.base));
            assert_eq!(path.as_ref(), "ws/table/metadata/m.avro");
            assert!(Arc::ptr_eq(
                &ctx.cache_for(&file).ok_or("missing file cache")?,
                ctx.cache.as_ref().ok_or("missing table cache")?,
            ));
        }
        Ok(())
    }

    #[tokio::test]
    async fn mixed_onelake_uris_use_the_file_store_and_cache_scope()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use datafusion::execution::object_store::DefaultObjectStoreRegistry;
        use object_store::memory::InMemory;

        use crate::table::cache::IcebergMetadataCache;

        let abfs = "abfss://ws@onelake.dfs.fabric.microsoft.com/";
        let wasb = "wasbs://other@onelake.blob.fabric.microsoft.com/";
        let https = "https://onelake.dfs.fabric.microsoft.com/";
        let blob = "https://onelake.blob.fabric.microsoft.com/";
        let workspace = "My%20Workspace%2520/";
        let key = "lake/t/key=a%2Fb/snap-1-01234567-89ab-cdef-0123-456789abcdef.avro";
        for (table, file, prefix, file_store) in [
            (
                format!("{https}{workspace}lake/t/"),
                format!("{blob}{workspace}{key}"),
                "My Workspace%20/",
                blob,
            ),
            (
                format!("{abfs}lake/t/"),
                format!("{https}{workspace}{key}"),
                "My Workspace%20/",
                https,
            ),
            (
                format!("{https}{workspace}lake/t/"),
                format!("{abfs}{key}"),
                "",
                abfs,
            ),
            (format!("{abfs}lake/t/"), format!("{wasb}{key}"), "", wasb),
            (format!("{wasb}lake/t/"), format!("{abfs}{key}"), "", abfs),
        ] {
            let table = Url::parse(&table)?;
            let file_url = Url::parse(&file)?;
            let (store_url, osu) = object_store_url_for_path(&table, &file)?;
            assert_eq!(store_url, file_url);
            assert_eq!(osu.as_str(), file_store);

            let registry = Arc::new(DefaultObjectStoreRegistry::new());
            let storage = Arc::new(InMemory::new());
            let path = ObjectPath::parse(format!("{prefix}{key}"))?;
            storage.put(&path, "manifest list".into()).await?;
            registry.register_store(&file_url, storage);
            let cache = Arc::new(IcebergMetadataCache::new(Some(60), Some(1024)));
            let ctx = StoreContext::new(Arc::new(InMemory::new()), &table)?
                .with_registry(registry)
                .with_cache(IcebergCacheContext::for_test(Arc::clone(&cache), &table));
            let expected_root = if table.scheme() == "https" {
                "My Workspace%20/lake/t"
            } else {
                "lake/t"
            };
            assert_eq!(ctx.prefix_path.as_ref(), expected_root);
            let budget = ManifestReadBudget::new(u64::MAX, usize::MAX);
            assert_eq!(budget.read_bytes(&ctx, &file).await?, "manifest list");

            let routed = ctx.cache_for(&file).ok_or("missing cache")?;
            let CacheLookup::Miss(guard) = routed.lookup_manifest_list(&path, 1) else {
                return Err("expected an empty cache".into());
            };
            routed.store_manifest_list(guard, Arc::new(ManifestList::new(vec![])));
            let direct = IcebergCacheContext::for_test(cache, &file_url).ok_or("missing cache")?;
            assert!(matches!(
                direct.lookup_manifest_list(&path, 1),
                CacheLookup::Hit(_)
            ));
        }
        Ok(())
    }

    #[tokio::test]
    async fn cross_authority_manifest_cache_isolates_identical_relative_paths()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use std::collections::HashMap;

        use datafusion::execution::object_store::DefaultObjectStoreRegistry;
        use object_store::memory::InMemory;

        use crate::spec::{
            DataContentType, DataFile, DataFileFormat, FormatVersion, ManifestEntry,
            ManifestMetadata, ManifestStatus, ManifestWriter, NestedField, PartitionSpec,
            PrimitiveType, Schema, Type,
        };
        use crate::table::cache::IcebergMetadataCache;

        let make_manifest_bytes = |data_path: &str| -> Result<Vec<u8>, Box<dyn std::error::Error>> {
            let schema = Schema::builder()
                .with_schema_id(0)
                .with_fields(vec![Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                ))])
                .build()?;
            let spec = PartitionSpec::builder().with_spec_id(0).build();
            let meta = ManifestMetadata::new(
                Arc::new(schema),
                0,
                spec,
                FormatVersion::V2,
                ManifestContentType::Data,
            );
            let mut writer = ManifestWriter::new(Some(1), None, meta);
            writer.add_entry(ManifestEntry::new(
                ManifestStatus::Added,
                Some(1),
                Some(1),
                Some(1),
                DataFile {
                    content: DataContentType::Data,
                    file_path: data_path.to_string(),
                    file_format: DataFileFormat::Parquet,
                    partition: vec![],
                    record_count: 1,
                    file_size_in_bytes: 100,
                    block_size_in_bytes: None,
                    column_sizes: HashMap::new(),
                    value_counts: HashMap::new(),
                    null_value_counts: HashMap::new(),
                    nan_value_counts: HashMap::new(),
                    lower_bounds: HashMap::new(),
                    upper_bounds: HashMap::new(),
                    key_metadata: None,
                    split_offsets: vec![],
                    equality_ids: vec![],
                    sort_order_id: None,
                    first_row_id: None,
                    partition_spec_id: 0,
                    referenced_data_file: None,
                    content_offset: None,
                    content_size_in_bytes: None,
                },
            ));
            Ok(writer.to_avro_bytes_v2()?)
        };

        let shared_meta = Arc::new(InMemory::new());
        let bucket_a = Arc::new(InMemory::new());
        let bucket_b = Arc::new(InMemory::new());

        let rel_path = ObjectPath::from("metadata/01234567-89ab-cdef-0123-456789abcdef-m0.avro");
        bucket_a
            .put(
                &rel_path,
                make_manifest_bytes("s3://bucket-a/data/from_a.parquet")?.into(),
            )
            .await?;
        bucket_b
            .put(
                &rel_path,
                make_manifest_bytes("s3://bucket-b/data/from_b.parquet")?.into(),
            )
            .await?;

        let registry = Arc::new(DefaultObjectStoreRegistry::new());
        registry.register_store(
            &Url::parse("s3://shared-meta")?,
            Arc::clone(&shared_meta) as _,
        );
        registry.register_store(&Url::parse("s3://bucket-a")?, Arc::clone(&bucket_a) as _);
        registry.register_store(&Url::parse("s3://bucket-b")?, Arc::clone(&bucket_b) as _);

        let metadata_cache = Arc::new(IcebergMetadataCache::new(Some(60), Some(1024)));
        let t1_url = Url::parse("s3://shared-meta/t1")?;
        let t2_url = Url::parse("s3://shared-meta/t2")?;
        let ctx1 = StoreContext::new(Arc::clone(&shared_meta) as _, &t1_url)?
            .with_registry(Arc::clone(&registry) as _)
            .with_cache(IcebergCacheContext::for_test(
                Arc::clone(&metadata_cache),
                &t1_url,
            ));
        let ctx2 = StoreContext::new(Arc::clone(&shared_meta) as _, &t2_url)?
            .with_registry(Arc::clone(&registry) as _)
            .with_cache(IcebergCacheContext::for_test(
                Arc::clone(&metadata_cache),
                &t2_url,
            ));

        let m1 = load_manifest_cached(
            &ctx1,
            "s3://bucket-a/metadata/01234567-89ab-cdef-0123-456789abcdef-m0.avro",
        )
        .await?;
        let m2 = load_manifest_cached(
            &ctx2,
            "s3://bucket-b/metadata/01234567-89ab-cdef-0123-456789abcdef-m0.avro",
        )
        .await?;

        assert_eq!(
            m1.entries()[0].data_file.file_path,
            "s3://bucket-a/data/from_a.parquet"
        );
        assert_eq!(
            m2.entries()[0].data_file.file_path,
            "s3://bucket-b/data/from_b.parquet"
        );
        Ok(())
    }
}
