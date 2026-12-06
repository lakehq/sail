// SPDX-License-Identifier: Apache-2.0

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, EvaluationType, SchedulingType,
};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, PlanProperties,
};
use datafusion_common::{Result, exec_err, internal_err};
use futures::{Stream, StreamExt};
use object_store::path::Path;
use sail_cache::scope::{ListingCacheGuard, ListingCacheInvalidation};

/// Wraps a listing table write plan and invalidates overlapping file listing cache
/// entries on completion, error, cancellation, or panic.
#[derive(Debug, Clone)]
pub struct ListingCacheInvalidationExec {
    input: Arc<dyn ExecutionPlan>,
    object_store_url: ObjectStoreUrl,
    path: Path,
    properties: Arc<PlanProperties>,
}

impl ListingCacheInvalidationExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        object_store_url: ObjectStoreUrl,
        path: Path,
    ) -> Self {
        let properties = Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new(input.schema()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            )
            .with_evaluation_type(EvaluationType::Eager)
            .with_scheduling_type(SchedulingType::Cooperative),
        );
        Self {
            input,
            object_store_url,
            path,
            properties,
        }
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn object_store_url(&self) -> &ObjectStoreUrl {
        &self.object_store_url
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl DisplayAs for ListingCacheInvalidationExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}: path={}", self.name(), self.path)
    }
}

impl ExecutionPlan for ListingCacheInvalidationExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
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
        let [input] = children.as_slice() else {
            return internal_err!("{} must have exactly one child", self.name());
        };
        Ok(Arc::new(Self::new(
            Arc::clone(input),
            self.object_store_url.clone(),
            self.path.clone(),
        )))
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
        let cache_guard =
            ListingCacheInvalidation::from_task_context(&context, self.object_store_url.clone())
                .map(|inv| inv.guard(self.path.clone()));
        let input = self.input.execute(0, context)?;
        Ok(Box::pin(ListingCacheInvalidationStream {
            schema: self.schema(),
            input,
            cache_guard,
        }))
    }
}

/// Passthrough stream that drops `input` before `cache_guard` (field declaration order),
/// and explicitly drops `cache_guard` before yielding stream termination or an error.
struct ListingCacheInvalidationStream {
    schema: SchemaRef,
    input: SendableRecordBatchStream,
    cache_guard: Option<ListingCacheGuard>,
}

impl Stream for ListingCacheInvalidationStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.input.poll_next_unpin(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(batch))) => Poll::Ready(Some(Ok(batch))),
            Poll::Ready(Some(Err(err))) => {
                self.cache_guard.take();
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(None) => {
                self.cache_guard.take();
                Poll::Ready(None)
            }
        }
    }
}

impl RecordBatchStream for ListingCacheInvalidationStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow::array::{ArrayRef, UInt64Array};
    use datafusion::datasource::listing::ListingTableUrl;
    use datafusion::execution::cache::cache_manager::{
        CacheManagerConfig, CachedFileList, ListFilesCache,
    };
    use datafusion::execution::cache::{Cache, TableScopedPath};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::prelude::SessionConfig;
    use futures::TryStreamExt;
    use sail_cache::file_listing_cache::MokaFileListingCache;
    use sail_cache::scope::listing_table_ref;

    use super::*;
    use crate::listing::commit::count_schema;

    #[derive(Debug)]
    enum ChildBehavior {
        Success(u64),
        Error,
        Pending,
    }

    #[derive(Debug)]
    struct TestChildExec {
        behavior: ChildBehavior,
        properties: Arc<PlanProperties>,
    }

    impl TestChildExec {
        fn new(behavior: ChildBehavior) -> Self {
            let properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(count_schema()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            ));
            Self {
                behavior,
                properties,
            }
        }
    }

    impl DisplayAs for TestChildExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "TestChildExec")
        }
    }

    impl ExecutionPlan for TestChildExec {
        fn name(&self) -> &'static str {
            "TestChildExec"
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
                return internal_err!("TestChildExec should not have children");
            }
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            let schema = self.schema();
            let stream: Pin<Box<dyn Stream<Item = Result<RecordBatch>> + Send>> =
                match self.behavior {
                    ChildBehavior::Success(count) => {
                        let array: ArrayRef = Arc::new(UInt64Array::from(vec![count]));
                        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![array])?;
                        Box::pin(futures::stream::once(async move { Ok(batch) }))
                    }
                    ChildBehavior::Error => {
                        Box::pin(futures::stream::once(
                            async move { exec_err!("write failed") },
                        ))
                    }
                    ChildBehavior::Pending => Box::pin(futures::stream::pending()),
                };
            Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
        }
    }

    fn task_context_with_cache(
        session_id: &str,
        cache: Option<Arc<MokaFileListingCache>>,
    ) -> Result<Arc<TaskContext>> {
        let cache_config = match &cache {
            Some(c) => CacheManagerConfig::default()
                .with_list_files_cache(Some(Arc::clone(c) as Arc<ListFilesCache>)),
            None => CacheManagerConfig::default().with_list_files_cache_limit(0),
        };
        let runtime_env = RuntimeEnvBuilder::new()
            .with_cache_manager(cache_config)
            .build_arc()?;
        let mut session_config = SessionConfig::new();
        if let Some(c) = cache {
            session_config = session_config.with_extension(c);
        }
        Ok(Arc::new(TaskContext::new(
            None,
            session_id.to_string(),
            session_config,
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            runtime_env,
        )))
    }

    fn put_entry(
        cache: &MokaFileListingCache,
        listing_url: &ListingTableUrl,
        session_id: &str,
        path: &str,
    ) -> TableScopedPath {
        let key = TableScopedPath {
            table: Some(listing_table_ref(listing_url, session_id)),
            path: Path::from(path),
        };
        cache.put(&key, CachedFileList::new(vec![]));
        key
    }

    #[tokio::test]
    async fn test_listing_cache_invalidation_exec_completion_error_and_drop() -> Result<()> {
        let memory_url = ObjectStoreUrl::parse("memory://")?;
        let memory_listing = ListingTableUrl::parse("memory:///")?;
        let s3_listing = ListingTableUrl::parse("s3://bucket-a/")?;
        let session_id = "sess-1";

        // 1. Normal completion invalidates overlapping entries before yielding None.
        let cache = Arc::new(MokaFileListingCache::new(None, None));
        let parent_key = put_entry(&cache, &memory_listing, session_id, "");
        let exact_key = put_entry(&cache, &memory_listing, session_id, "table");
        let child_key = put_entry(&cache, &memory_listing, session_id, "table/p=1");
        let sibling_key = put_entry(&cache, &memory_listing, session_id, "table_other");
        let other_sess_key = put_entry(&cache, &memory_listing, "sess-2", "table");
        let other_store_key = put_entry(&cache, &s3_listing, session_id, "table");

        let ctx = task_context_with_cache(session_id, Some(Arc::clone(&cache)))?;
        let exec = ListingCacheInvalidationExec::new(
            Arc::new(TestChildExec::new(ChildBehavior::Success(7))),
            memory_url.clone(),
            Path::from("table"),
        );
        let mut stream = exec.execute(0, Arc::clone(&ctx))?;
        let first = stream.next().await.transpose()?;
        assert!(first.is_some());
        // Still live until stream terminates.
        assert!(cache.contains_key(&exact_key));
        // End-of-stream drops the guard before returning None.
        assert!(stream.next().await.is_none());
        assert!(!cache.contains_key(&parent_key));
        assert!(!cache.contains_key(&exact_key));
        assert!(!cache.contains_key(&child_key));
        assert!(cache.contains_key(&sibling_key));
        assert!(cache.contains_key(&other_sess_key));
        assert!(cache.contains_key(&other_store_key));

        // 2. Child stream error invalidates immediately before returning the error.
        let exact_key = put_entry(&cache, &memory_listing, session_id, "table");
        let exec = ListingCacheInvalidationExec::new(
            Arc::new(TestChildExec::new(ChildBehavior::Error)),
            memory_url.clone(),
            Path::from("table"),
        );
        let mut stream = exec.execute(0, Arc::clone(&ctx))?;
        let err = stream.next().await;
        assert!(matches!(err, Some(Err(_))));
        assert!(!cache.contains_key(&exact_key));
        assert!(cache.contains_key(&sibling_key));

        // 3. Dropping an unfinished stream (cancellation) still invalidates.
        let exact_key = put_entry(&cache, &memory_listing, session_id, "table");
        let exec = ListingCacheInvalidationExec::new(
            Arc::new(TestChildExec::new(ChildBehavior::Pending)),
            memory_url.clone(),
            Path::from("table"),
        );
        {
            let _stream = exec.execute(0, Arc::clone(&ctx))?;
            assert!(cache.contains_key(&exact_key));
        }
        assert!(!cache.contains_key(&exact_key));
        assert!(cache.contains_key(&sibling_key));

        // 4. Works cleanly when no listing cache is configured.
        let ctx_no_cache = task_context_with_cache(session_id, None)?;
        let exec = ListingCacheInvalidationExec::new(
            Arc::new(TestChildExec::new(ChildBehavior::Success(3))),
            memory_url,
            Path::from("table"),
        );
        let batches: Vec<RecordBatch> = exec.execute(0, ctx_no_cache)?.try_collect().await?;
        assert_eq!(batches.len(), 1);
        assert!(exec.execute(1, ctx).is_err());
        Ok(())
    }
}
