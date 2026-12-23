// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::sync::Arc;

use moka::future::Cache;
use sail_common::runtime::HandleExt;
use sail_common_datafusion::catalog::TableStatus;

use crate::error::{CatalogError, CatalogResult};
use crate::provider::{CatalogProvider, Namespace};

/// Cache invalidation callback exposed by [`crate::provider::CachingCatalogProvider`]
/// so mutating port operations automatically invalidate cached table listings without
/// per-method wrapper forwarding.
#[derive(Clone, Default)]
pub struct CatalogCacheInvalidator {
    table_caches: Vec<Cache<Namespace, Vec<TableStatus>>>,
}

impl CatalogCacheInvalidator {
    pub(crate) fn from_table_cache(
        cache: Option<Cache<Namespace, Vec<TableStatus>>>,
    ) -> Option<Self> {
        cache.map(|c| Self {
            table_caches: vec![c],
        })
    }

    pub fn chain(mut self, other: Option<Self>) -> Self {
        if let Some(other) = other {
            self.table_caches.extend(other.table_caches);
        }
        self
    }

    pub async fn invalidate_tables(&self, database: &Namespace) {
        for cache in &self.table_caches {
            cache.invalidate(database).await;
        }
    }

    pub fn invalidate_all_tables(&self) {
        for cache in &self.table_caches {
            cache.invalidate_all();
        }
    }
}

pub(super) enum CacheInvalidation {
    None,
    Database(Namespace),
    DatabaseOnOkOrUnknown(Namespace),
    AllTables,
}

impl CacheInvalidation {
    async fn apply(&self, invalidator: &CatalogCacheInvalidator, is_ok_or_unknown: bool) {
        match self {
            Self::None => {}
            Self::Database(database) => invalidator.invalidate_tables(database).await,
            Self::DatabaseOnOkOrUnknown(database) => {
                if is_ok_or_unknown {
                    invalidator.invalidate_tables(database).await;
                }
            }
            Self::AllTables => invalidator.invalidate_all_tables(),
        }
    }
}

pub(super) async fn run_port_read<P, T, F, Fut>(
    provider: &Arc<P>,
    op: &'static str,
    f: F,
) -> CatalogResult<T>
where
    P: CatalogProvider + ?Sized + 'static,
    T: Send + 'static,
    F: FnOnce(Arc<P>) -> Fut + Send + 'static,
    Fut: Future<Output = CatalogResult<T>> + Send,
{
    let inner = Arc::clone(provider);
    if let Some(handle) = provider.execution_runtime() {
        handle
            .run(async move { f(inner).await })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute {op}: {e}")))?
    } else {
        f(inner).await
    }
}

pub(super) async fn run_port_write<P, T, F, Fut>(
    provider: &Arc<P>,
    op: &'static str,
    invalidation: CacheInvalidation,
    f: F,
) -> CatalogResult<T>
where
    P: CatalogProvider + ?Sized + 'static,
    T: Send + 'static,
    F: FnOnce(Arc<P>) -> Fut + Send + 'static,
    Fut: Future<Output = CatalogResult<T>> + Send,
{
    let inner = Arc::clone(provider);
    let cache = provider.cache_invalidator();
    if let Some(handle) = provider.execution_runtime() {
        handle
            .spawn_detached(async move {
                let result = f(inner).await;
                if let Some(cache) = cache {
                    let is_ok_or_unknown =
                        matches!(result, Ok(_) | Err(CatalogError::CommitStateUnknown(_)));
                    invalidation.apply(&cache, is_ok_or_unknown).await;
                }
                result
            })
            .await
            .map_err(|e| CatalogError::External(format!("Failed to execute {op}: {e}")))?
    } else {
        let result = f(inner).await;
        if let Some(cache) = cache {
            let is_ok_or_unknown =
                matches!(result, Ok(_) | Err(CatalogError::CommitStateUnknown(_)));
            invalidation.apply(&cache, is_ok_or_unknown).await;
        }
        result
    }
}

pub(super) async fn run_port_commit<P, T, F, Fut, J>(
    provider: &Arc<P>,
    invalidation: CacheInvalidation,
    detach_for_cache: bool,
    on_join_error: J,
    f: F,
) -> CatalogResult<T>
where
    P: CatalogProvider + ?Sized + 'static,
    T: Send + 'static,
    F: FnOnce(Arc<P>) -> Fut + Send + 'static,
    Fut: Future<Output = CatalogResult<T>> + Send,
    J: FnOnce(String) -> CatalogResult<T>,
{
    let inner = Arc::clone(provider);
    let cache = provider.cache_invalidator();
    if let Some(handle) = provider.execution_runtime() {
        handle
            .spawn_detached(async move {
                let result = f(inner).await;
                if let Some(cache) = cache {
                    let is_ok_or_unknown =
                        matches!(result, Ok(_) | Err(CatalogError::CommitStateUnknown(_)));
                    invalidation.apply(&cache, is_ok_or_unknown).await;
                }
                result
            })
            .await
            .unwrap_or_else(|e| on_join_error(e.to_string()))
    } else if detach_for_cache && cache.is_some() {
        tokio::spawn(async move {
            let result = f(inner).await;
            if let Some(cache) = cache {
                let is_ok_or_unknown =
                    matches!(result, Ok(_) | Err(CatalogError::CommitStateUnknown(_)));
                invalidation.apply(&cache, is_ok_or_unknown).await;
            }
            result
        })
        .await
        .unwrap_or_else(|e| on_join_error(e.to_string()))
    } else {
        let result = f(inner).await;
        if let Some(cache) = cache {
            let is_ok_or_unknown =
                matches!(result, Ok(_) | Err(CatalogError::CommitStateUnknown(_)));
            invalidation.apply(&cache, is_ok_or_unknown).await;
        }
        result
    }
}
