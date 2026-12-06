// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::TaskContext;
use datafusion_common::{DataFusionError, Result};
use moka::future::Cache as FutureCache;
use sail_cache::scope::{TableCacheScope, vended_table_cache_scope};
use url::Url;

use crate::delta_log::{LogStoreRef, StorageConfig};
use crate::snapshot::{CatalogManagedCommitSet, DeltaSnapshotConfig};
use crate::table::{DeltaSnapshot, DeltaTable, create_logstore_with_object_store};

const DEFAULT_MAX_ENTRIES: u64 = 1024;

/// The key of a table that is loaded at a version. Including the planner-observed Delta table UUID
/// (`table_id`) prevents serving a stale cached snapshot if a table is dropped and recreated at the
/// same URL and version (including when old JSON commit files have expired) without issuing a
/// storage `HEAD` on cache lookups. A version of a catalog-managed table is loaded with catalog
/// commits, which are identified by their versions and their files. What a catalog tells about the
/// latest version of the table is not part of the key, since it changes with every commit to the
/// table while the version stays the same.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) struct TableCacheKey {
    pub(crate) table_url: String,
    pub(crate) table_id: String,
    pub(crate) version: i64,
    pub(crate) catalog_managed_commits: Option<Vec<(i64, String)>>,
    pub(crate) vended_scope: Option<String>,
}

impl TableCacheKey {
    fn new(
        table_url: &Url,
        table_id: &str,
        version: i64,
        catalog_managed_commits: Option<&CatalogManagedCommitSet>,
        vended_scope: Option<String>,
    ) -> Self {
        Self {
            table_url: table_url.to_string(),
            table_id: table_id.to_string(),
            version,
            catalog_managed_commits: catalog_managed_commits.map(|commits| {
                commits
                    .commits
                    .iter()
                    .map(|commit| (commit.version, commit.file_name.clone()))
                    .collect()
            }),
            vended_scope,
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
        table_id: &str,
        version: i64,
        catalog_managed_commits: Option<&CatalogManagedCommitSet>,
    ) -> Result<Arc<CachedTable>> {
        if table_id.is_empty() {
            return load_table_uncached(
                context,
                table_url,
                version,
                catalog_managed_commits.cloned(),
            )
            .await;
        }
        let cache_scope = || match vended_table_cache_scope(context, table_url) {
            TableCacheScope::Ambient => Some(None),
            TableCacheScope::Scoped(scope) => Some(Some(scope)),
            TableCacheScope::Bypass => None,
        };
        if let Some(vended_scope) = cache_scope() {
            let key = TableCacheKey::new(
                table_url,
                table_id,
                version,
                catalog_managed_commits,
                vended_scope,
            );
            return self
                .cache
                .try_get_with(key, async {
                    load_table_uncached(
                        context,
                        table_url,
                        version,
                        catalog_managed_commits.cloned(),
                    )
                    .await
                })
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)));
        }
        let loaded = load_table_uncached(
            context,
            table_url,
            version,
            catalog_managed_commits.cloned(),
        )
        .await?;
        if let Some(vended_scope) = cache_scope() {
            let key = TableCacheKey::new(
                table_url,
                table_id,
                version,
                catalog_managed_commits,
                vended_scope,
            );
            self.cache.insert(key, Arc::clone(&loaded)).await;
        }
        Ok(loaded)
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
    use super::*;

    #[test]
    fn table_cache_key_is_stable_without_catalog_commits() {
        let url = Url::parse("file:///tmp/table").unwrap();

        assert_eq!(
            TableCacheKey::new(&url, "table-a", 7, None, None),
            TableCacheKey::new(&url, "table-a", 7, None, None)
        );
        assert_ne!(
            TableCacheKey::new(&url, "table-a", 7, None, None),
            TableCacheKey::new(&url, "table-a", 8, None, None)
        );
        assert_ne!(
            TableCacheKey::new(&url, "table-a", 7, None, None),
            TableCacheKey::new(&url, "table-b", 7, None, None)
        );
    }

    #[test]
    fn table_cache_key_separates_vended_scopes() {
        let url = Url::parse("s3://bucket/table").unwrap();

        assert_ne!(
            TableCacheKey::new(&url, "table-a", 7, None, Some("vended 1:1:1".to_string())),
            TableCacheKey::new(&url, "table-a", 7, None, Some("vended 1:1:2".to_string()))
        );
        assert_ne!(
            TableCacheKey::new(&url, "table-a", 7, None, Some("vended 1:1:1".to_string())),
            TableCacheKey::new(&url, "table-a", 7, None, None)
        );
    }
}
