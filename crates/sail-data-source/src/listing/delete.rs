// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::RecordBatch;
use datafusion::arrow::datatypes::Schema;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_common::{Result, exec_err, internal_err};
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use sail_cache::scope::ListingCacheInvalidation;

/// Deletes all object-store files under a listing table output path.
#[derive(Debug, Clone)]
pub struct FileDeleteExec {
    object_store_url: ObjectStoreUrl,
    path: Path,
    properties: Arc<PlanProperties>,
}

impl FileDeleteExec {
    pub fn new(object_store_url: ObjectStoreUrl, path: Path) -> Self {
        let schema = Arc::new(Schema::empty());
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            object_store_url,
            path,
            properties,
        }
    }

    pub fn object_store_url(&self) -> &ObjectStoreUrl {
        &self.object_store_url
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl DisplayAs for FileDeleteExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}: path={}", self.name(), self.path)
    }
}

impl ExecutionPlan for FileDeleteExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return internal_err!("{} should not have children", self.name());
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return exec_err!(
                "{} expects only partition 0 but got {}",
                self.name(),
                partition
            );
        }
        let object_store_url = self.object_store_url.clone();
        let path = self.path.clone();
        let stream = futures::stream::once(async move {
            let store = context.runtime_env().object_store(&object_store_url)?;
            let _cache_guard =
                ListingCacheInvalidation::from_task_context(&context, object_store_url)
                    .map(|inv| inv.guard(path.clone()));
            let files = store.list(Some(&path)).map_ok(|meta| meta.location).boxed();
            store
                .delete_stream(files)
                .try_for_each(|_| futures::future::ready(Ok(())))
                .await?;
            Ok(RecordBatch::new_empty(Arc::new(Schema::empty())))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use datafusion::datasource::listing::ListingTableUrl;
    use datafusion::execution::cache::cache_manager::{
        CacheManagerConfig, CachedFileList, ListFilesCache,
    };
    use datafusion::execution::cache::{Cache, TableScopedPath};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::SessionConfig;
    use object_store::memory::InMemory;
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
    use sail_cache::file_listing_cache::MokaFileListingCache;
    use sail_cache::scope::listing_table_ref;

    use super::*;

    #[tokio::test]
    async fn test_file_delete_exec_invalidates_overlapping_listing_cache_entries() -> Result<()> {
        let store = Arc::new(InMemory::new());
        store
            .put(&Path::from("table/part-0.csv"), PutPayload::from("a\n1\n"))
            .await?;
        store
            .put(
                &Path::from("table_other/part-0.csv"),
                PutPayload::from("a\n2\n"),
            )
            .await?;

        let memory_url = ObjectStoreUrl::parse("memory://")?;
        let memory_listing = ListingTableUrl::parse("memory:///")?;
        let s3_listing = ListingTableUrl::parse("s3://bucket-a/")?;
        let session_id = "sess-1";

        let cache = Arc::new(MokaFileListingCache::new(None, None));
        let put_entry = |listing_url: &ListingTableUrl, sess: &str, path: &str| {
            let key = TableScopedPath {
                table: Some(listing_table_ref(listing_url, sess)),
                path: Path::from(path),
            };
            cache.put(&key, CachedFileList::new(vec![]));
            key
        };

        let parent_key = put_entry(&memory_listing, session_id, "");
        let exact_key = put_entry(&memory_listing, session_id, "table");
        let child_key = put_entry(&memory_listing, session_id, "table/p=1");
        let sibling_key = put_entry(&memory_listing, session_id, "table_other");
        let other_sess_key = put_entry(&memory_listing, "sess-2", "table");
        let other_store_key = put_entry(&s3_listing, session_id, "table");

        let cache_config = CacheManagerConfig::default()
            .with_list_files_cache(Some(Arc::clone(&cache) as Arc<ListFilesCache>));
        let runtime_env = RuntimeEnvBuilder::new()
            .with_cache_manager(cache_config)
            .build_arc()?;
        runtime_env.register_object_store(
            memory_url.as_ref(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        let session_config = SessionConfig::new().with_extension(Arc::clone(&cache));
        let ctx = Arc::new(TaskContext::new(
            None,
            session_id.to_string(),
            session_config,
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            runtime_env,
        ));

        let exec = FileDeleteExec::new(memory_url, Path::from("table"));
        let batches: Vec<RecordBatch> = exec.execute(0, ctx)?.try_collect().await?;
        assert_eq!(batches.len(), 1);
        assert!(store.get(&Path::from("table/part-0.csv")).await.is_err());
        assert!(
            store
                .get(&Path::from("table_other/part-0.csv"))
                .await
                .is_ok()
        );

        assert!(!cache.contains_key(&parent_key));
        assert!(!cache.contains_key(&exact_key));
        assert!(!cache.contains_key(&child_key));
        assert!(cache.contains_key(&sibling_key));
        assert!(cache.contains_key(&other_sess_key));
        assert!(cache.contains_key(&other_store_key));
        Ok(())
    }
}
