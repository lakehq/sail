// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::TaskContext;
use datafusion_common::{DataFusionError, Result};
use moka::future::Cache as FutureCache;
use object_store::{Error as ObjectStoreError, ObjectMeta, ObjectStoreExt};
use url::Url;

use crate::delta_log::{LogStoreRef, StorageConfig};
use crate::snapshot::{CatalogManagedCommitSet, DeltaSnapshotConfig};
use crate::spec::commit_path;
use crate::table::{DeltaSnapshot, DeltaTable, create_logstore_with_object_store};

const DEFAULT_MAX_ENTRIES: u64 = 1024;

/// The storage identity of a published commit file, used to prevent serving a stale cached
/// snapshot if a table is dropped and recreated at the same URL and version (for example v0).
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) struct CommitObjectIdentity {
    e_tag: Option<String>,
    version: Option<String>,
    last_modified_nanos: Option<i64>,
    size: u64,
}

impl CommitObjectIdentity {
    fn from_meta(meta: &ObjectMeta) -> Self {
        Self {
            e_tag: meta.e_tag.clone(),
            version: meta.version.clone(),
            last_modified_nanos: meta.last_modified.timestamp_nanos_opt(),
            size: meta.size,
        }
    }
}

/// The key of a table that is loaded at a version. A version of a catalog-managed table is
/// loaded with catalog commits, which are identified by their versions and their files.
/// What a catalog tells about the latest version of the table is not part of the key, since
/// it changes with every commit to the table while the version stays the same.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) struct TableCacheKey {
    pub(crate) table_url: String,
    pub(crate) version: i64,
    pub(crate) catalog_managed_commits: Option<Vec<(i64, String)>>,
    pub(crate) commit_identity: Option<CommitObjectIdentity>,
}

impl TableCacheKey {
    fn new(
        table_url: &Url,
        version: i64,
        catalog_managed_commits: Option<&CatalogManagedCommitSet>,
        commit_identity: Option<CommitObjectIdentity>,
    ) -> Self {
        Self {
            table_url: table_url.to_string(),
            version,
            catalog_managed_commits: catalog_managed_commits.map(|commits| {
                commits
                    .commits
                    .iter()
                    .map(|commit| (commit.version, commit.file_name.clone()))
                    .collect()
            }),
            commit_identity,
        }
    }
}

pub(crate) struct CachedTable {
    pub(crate) snapshot: Arc<DeltaSnapshot>,
    pub(crate) log_store: LogStoreRef,
}

pub struct DeltaTableCache {
    cache: FutureCache<TableCacheKey, Arc<CachedTable>>,
}

impl DeltaTableCache {
    pub fn new(max_entries: u64) -> Self {
        let cache = FutureCache::builder().max_capacity(max_entries).build();
        Self { cache }
    }

    /// Returns the table at the version, which is loaded with the catalog commits for a
    /// catalog-managed table. The catalog is not asked.
    pub(crate) async fn get(
        &self,
        context: &TaskContext,
        table_url: &Url,
        version: i64,
        catalog_managed_commits: Option<&CatalogManagedCommitSet>,
    ) -> Result<Arc<CachedTable>> {
        let log_store = create_task_log_store(context, table_url)?;
        // Unpublished catalog-managed commits already carry a unique per-commit UUID filename in
        // `catalog_managed_commits`. For published commits (including v0), verify the commit
        // object identity via HEAD so dropping and recreating a table at the same URL and
        // version never returns a stale cached snapshot.
        let is_unpublished_catalog_commit = catalog_managed_commits.is_some_and(|commits| {
            commits
                .commits
                .iter()
                .any(|commit| commit.version == version)
        });
        let commit_identity = if is_unpublished_catalog_commit {
            None
        } else {
            let path = commit_path(version);
            match log_store.object_store(None).head(&path).await {
                Ok(meta) => Some(CommitObjectIdentity::from_meta(&meta)),
                Err(ObjectStoreError::NotFound { .. }) => None,
                Err(_) => {
                    return load_table_with_log_store(
                        log_store,
                        version,
                        catalog_managed_commits.cloned(),
                    )
                    .await;
                }
            }
        };
        let key = TableCacheKey::new(table_url, version, catalog_managed_commits, commit_identity);
        let catalog_managed_commits = catalog_managed_commits.cloned();
        self.cache
            .try_get_with(key, async move {
                load_table_with_log_store(log_store, version, catalog_managed_commits).await
            })
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }
}

impl Default for DeltaTableCache {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_ENTRIES)
    }
}

impl sail_common_datafusion::extension::SessionExtension for DeltaTableCache {
    fn name() -> &'static str {
        "delta_table_cache"
    }
}

fn create_task_log_store(context: &TaskContext, table_url: &Url) -> Result<LogStoreRef> {
    let object_store = context
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    create_logstore_with_object_store(object_store, table_url.clone(), StorageConfig)
        .map_err(|e| DataFusionError::External(Box::new(e)))
}

async fn load_table_with_log_store(
    log_store: LogStoreRef,
    version: i64,
    catalog_managed_commits: Option<CatalogManagedCommitSet>,
) -> Result<Arc<CachedTable>> {
    let table_config = DeltaSnapshotConfig {
        require_files: false,
        catalog_managed_commits,
        ..Default::default()
    };
    let mut table = DeltaTable::new(log_store, table_config);
    table
        .load_version(version)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    cached_table(table)
}

pub(crate) async fn load_table_uncached(
    context: &TaskContext,
    table_url: &Url,
    version: i64,
    catalog_managed_commits: Option<CatalogManagedCommitSet>,
) -> Result<Arc<CachedTable>> {
    let log_store = create_task_log_store(context, table_url)?;
    load_table_with_log_store(log_store, version, catalog_managed_commits).await
}

fn cached_table(table: DeltaTable) -> Result<Arc<CachedTable>> {
    let snapshot = table
        .snapshot()
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .clone();
    Ok(Arc::new(CachedTable {
        snapshot,
        log_store: table.log_store(),
    }))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::collections::HashMap;

    use datafusion::prelude::SessionContext;
    use object_store::memory::InMemory;
    use object_store::path::Path;

    use super::*;
    use crate::snapshot::CatalogManagedCommitFile;
    use crate::spec::{Action, DataType, Metadata, Protocol, StructField, StructType};

    fn commits(latest_table_version: i64, files: &[(i64, &str)]) -> CatalogManagedCommitSet {
        CatalogManagedCommitSet {
            latest_table_version,
            commits: files
                .iter()
                .map(|(version, file_name)| CatalogManagedCommitFile {
                    version: *version,
                    file_name: file_name.to_string(),
                    file_size: 0,
                    file_modification_timestamp: 0,
                })
                .collect(),
        }
    }

    #[test]
    fn table_cache_key_is_stable_without_catalog_commits() {
        let url = Url::parse("file:///tmp/table").unwrap();

        assert_eq!(
            TableCacheKey::new(&url, 7, None, None),
            TableCacheKey::new(&url, 7, None, None)
        );
        assert_ne!(
            TableCacheKey::new(&url, 7, None, None),
            TableCacheKey::new(&url, 8, None, None)
        );
    }

    #[test]
    fn table_cache_key_does_not_change_with_the_latest_version_of_the_table() {
        let url = Url::parse("file:///tmp/table").unwrap();
        let files = [(6, "6.a.json"), (7, "7.b.json")];

        assert_eq!(
            TableCacheKey::new(&url, 7, Some(&commits(7, &files)), None),
            TableCacheKey::new(&url, 7, Some(&commits(9, &files)), None)
        );
    }

    #[test]
    fn table_cache_key_separates_catalog_commits() {
        let url = Url::parse("file:///tmp/table").unwrap();

        assert_ne!(
            TableCacheKey::new(&url, 7, Some(&commits(7, &[(7, "7.a.json")])), None),
            TableCacheKey::new(&url, 7, Some(&commits(7, &[(7, "7.b.json")])), None)
        );
        // A table that is not catalog-managed is not loaded as a catalog-managed table
        // whose commits are all published.
        assert_ne!(
            TableCacheKey::new(&url, 7, Some(&commits(7, &[])), None),
            TableCacheKey::new(&url, 7, None, None)
        );
    }

    #[tokio::test]
    async fn table_cache_reloads_when_v0_table_is_dropped_and_recreated_at_same_url() -> Result<()>
    {
        let store = Arc::new(InMemory::new());
        let table_url = Url::parse("memory:///recreated_v0/").unwrap();
        let ctx = SessionContext::new();
        ctx.runtime_env()
            .register_object_store(&table_url, store.clone());
        let task_ctx = ctx.task_ctx();
        let cache = DeltaTableCache::default();

        let write_v0 = |col_name: &str, data_type: DataType| {
            let schema =
                StructType::try_new(vec![StructField::new(col_name, data_type, true)]).unwrap();
            let protocol = Protocol::new(1, 2, None, None);
            let metadata =
                Metadata::try_new(None, None, schema, vec![], 0, HashMap::new()).unwrap();
            format!(
                "{}\n{}\n",
                serde_json::to_string(&Action::Protocol(protocol)).unwrap(),
                serde_json::to_string(&Action::Metadata(metadata)).unwrap(),
            )
        };

        let log_path = Path::from("recreated_v0/_delta_log/00000000000000000000.json");
        store
            .put(&log_path, write_v0("old_col", DataType::INTEGER).into())
            .await
            .unwrap();
        let first = cache.get(task_ctx.as_ref(), &table_url, 0, None).await?;
        assert_eq!(first.snapshot.schema().fields().len(), 1);
        assert_eq!(first.snapshot.schema().field(0).name(), "old_col");

        // Drop and recreate a different v0 table at the exact same URL.
        store
            .put(&log_path, write_v0("new_col", DataType::STRING).into())
            .await
            .unwrap();
        let second = cache.get(task_ctx.as_ref(), &table_url, 0, None).await?;
        assert_eq!(second.snapshot.schema().fields().len(), 1);
        assert_eq!(second.snapshot.schema().field(0).name(), "new_col");
        assert_ne!(
            first.snapshot.metadata().id(),
            second.snapshot.metadata().id()
        );
        Ok(())
    }
}
