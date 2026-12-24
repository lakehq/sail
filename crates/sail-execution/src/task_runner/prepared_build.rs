// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};

use datafusion::arrow::datatypes::DataType;
use datafusion::common::JoinType;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode, PreparedHashJoinBuild};
use datafusion::physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, ExecutionPlanProperties, ReplaceChildrenOptions,
};
use log::debug;
use sail_common::config::ClusterConfig;
use tokio::sync::OnceCell;

use crate::error::ExecutionResult;
use crate::id::{JobId, WorkerId};
use crate::plan::StageInputExec;
use crate::task::definition::{TaskInput, TaskInputKey, TaskInputLocator};

/// Retention budget for the worker-level shared broadcast hash-join build cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreparedHashBuildCacheOptions {
    pub max_entry_bytes: usize,
    pub max_total_bytes: usize,
}

impl From<&ClusterConfig> for PreparedHashBuildCacheOptions {
    fn from(config: &ClusterConfig) -> Self {
        Self {
            max_entry_bytes: config.prepared_hash_build_cache_max_entry_bytes,
            max_total_bytes: config.prepared_hash_build_cache_max_total_bytes,
        }
    }
}

#[cfg(test)]
impl Default for PreparedHashBuildCacheOptions {
    fn default() -> Self {
        Self {
            max_entry_bytes: 64 * 1024 * 1024,
            max_total_bytes: 256 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum BuildLocatorIdentity {
    Driver(Vec<(usize, usize, usize)>),
    Worker(Vec<(WorkerId, usize, usize, usize)>),
    Storage(Vec<(usize, usize, usize)>),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct BuildInputIdentity {
    stage: usize,
    locator: BuildLocatorIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct PreparedBuildKey {
    job_id: JobId,
    stage: usize,
    join_ordinal: usize,
    inputs: Vec<BuildInputIdentity>,
}

type PreparedBuildCell = Arc<OnceCell<Arc<PreparedHashJoinBuild>>>;

struct CacheEntry {
    cell: PreparedBuildCell,
    bytes: Option<usize>,
}

#[derive(Default)]
struct PreparedBuildCacheState {
    entries: HashMap<PreparedBuildKey, CacheEntry>,
    order: VecDeque<PreparedBuildKey>,
}

impl PreparedBuildCacheState {
    fn total_bytes(&self) -> usize {
        self.entries.values().filter_map(|e| e.bytes).sum()
    }
}

/// Per-`TaskRunnerActor` (per-session) cache of DataFusion [`PreparedHashJoinBuild`] instances
/// shared across sibling tasks of the same `(job_id, stage)` running `CollectLeft` broadcast joins.
///
/// Limits are a retention budget enforced after a build completes: entries are retained until
/// evicted by the FIFO byte cap (`max_total_bytes`) or cleared on [`Self::close_job`].
pub(crate) struct PreparedHashBuildCache {
    options: PreparedHashBuildCacheOptions,
    state: Mutex<PreparedBuildCacheState>,
}

impl PreparedHashBuildCache {
    pub(crate) fn new(options: PreparedHashBuildCacheOptions) -> Self {
        Self {
            options,
            state: Mutex::new(PreparedBuildCacheState::default()),
        }
    }

    pub(crate) fn is_disabled(&self) -> bool {
        self.options.max_total_bytes == 0 || self.options.max_entry_bytes == 0
    }

    fn effective_entry_cap(&self) -> usize {
        self.options
            .max_entry_bytes
            .min(self.options.max_total_bytes)
    }

    fn lock(&self) -> MutexGuard<'_, PreparedBuildCacheState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn get_or_create_cell(&self, key: &PreparedBuildKey) -> PreparedBuildCell {
        let mut state = self.lock();
        Arc::clone(
            &state
                .entries
                .entry(key.clone())
                .or_insert_with(|| CacheEntry {
                    cell: Arc::new(OnceCell::new()),
                    bytes: None,
                })
                .cell,
        )
    }

    fn record_size(&self, key: PreparedBuildKey, cell: &PreparedBuildCell, bytes: usize) {
        let mut state = self.lock();
        let Some(entry) = state.entries.get_mut(&key) else {
            return;
        };
        if !Arc::ptr_eq(&entry.cell, cell) {
            return;
        }
        debug_assert!(entry.bytes.is_none());
        entry.bytes = Some(bytes);
        state.order.push_back(key.clone());
        while state.total_bytes() > self.options.max_total_bytes {
            let Some(oldest) = state.order.pop_front() else {
                break;
            };
            debug_assert_ne!(oldest, key);
            state.entries.remove(&oldest);
        }
    }

    fn remove_key(&self, key: &PreparedBuildKey, cell: &PreparedBuildCell) {
        let mut state = self.lock();
        if state
            .entries
            .get(key)
            .is_some_and(|entry| Arc::ptr_eq(&entry.cell, cell))
        {
            state.entries.remove(key);
            state.order.retain(|k| k != key);
        }
    }

    pub(crate) fn close_job(&self, job_id: JobId) {
        let mut state = self.lock();
        state.entries.retain(|k, _| k.job_id != job_id);
        state.order.retain(|k| k.job_id != job_id);
    }

    pub(super) async fn get_or_prepare(
        &self,
        key: PreparedBuildKey,
        join: &HashJoinExec,
        context: &Arc<TaskContext>,
    ) -> ExecutionResult<Arc<PreparedHashJoinBuild>> {
        let cell = self.get_or_create_cell(&key);
        let cell_for_init = Arc::clone(&cell);
        let prepared = cell
            .get_or_try_init(|| async move {
                let prepared_res = async {
                    let input_stream = join.left().execute(0, Arc::clone(context))?;
                    join.prepare_build(
                        input_stream,
                        Arc::clone(context.memory_pool()),
                        Arc::clone(context.session_config().options()),
                    )
                    .await
                }
                .await;
                match prepared_res {
                    Ok(prepared) => {
                        let bytes = prepared.reserved_bytes();
                        let entry_cap = self.effective_entry_cap();
                        let cached = bytes <= entry_cap;
                        debug!(
                            "prepared shared hash join build for job {} stage {} join #{}: {} rows, {} bytes (cap {}, cached={})",
                            key.job_id,
                            key.stage,
                            key.join_ordinal,
                            prepared.num_rows(),
                            bytes,
                            entry_cap,
                            cached,
                        );
                        if cached {
                            self.record_size(key, &cell_for_init, bytes);
                        } else {
                            self.remove_key(&key, &cell_for_init);
                        }
                        Ok(prepared)
                    }
                    Err(err) => {
                        // Do not re-execute `join.left()` after `execute(0)` has started
                        // because single-use shuffle streams cannot be safely re-read.
                        self.remove_key(&key, &cell_for_init);
                        Err(err)
                    }
                }
            })
            .await?;
        Ok(Arc::clone(prepared))
    }

    #[cfg(test)]
    pub(crate) fn entry_count(&self) -> usize {
        self.lock().entries.len()
    }

    #[cfg(test)]
    pub(crate) fn total_bytes(&self) -> usize {
        self.lock().total_bytes()
    }
}

fn single_partition_keys<T>(keys: &[Vec<T>]) -> Option<&[T]> {
    (keys.len() == 1).then(|| keys[0].as_slice())
}

fn encode_input_keys(keys: &[TaskInputKey]) -> Vec<(usize, usize, usize)> {
    keys.iter()
        .map(|k| (k.partition, k.attempt, k.channel))
        .collect()
}

fn build_input_identity(input: &TaskInput) -> Option<BuildInputIdentity> {
    if !input.replicated {
        return None;
    }
    let locator = match input.locator.as_ref() {
        TaskInputLocator::Driver { keys } => {
            BuildLocatorIdentity::Driver(encode_input_keys(single_partition_keys(keys)?))
        }
        TaskInputLocator::Worker { keys } => BuildLocatorIdentity::Worker(
            single_partition_keys(keys)?
                .iter()
                .map(|(w, k)| (*w, k.partition, k.attempt, k.channel))
                .collect(),
        ),
        TaskInputLocator::Storage { keys } => {
            BuildLocatorIdentity::Storage(encode_input_keys(single_partition_keys(keys)?))
        }
        // External shuffle service locators do not carry stage attempt identity.
        TaskInputLocator::ShuffleService { .. } => return None,
    };
    Some(BuildInputIdentity {
        stage: input.stage,
        locator,
    })
}

fn is_prepared_build_eligible(join: &HashJoinExec) -> bool {
    if *join.join_type() != JoinType::Inner
        || *join.partition_mode() != PartitionMode::CollectLeft
        || join.null_aware
        || join.left().output_partitioning().partition_count() != 1
    {
        return false;
    }
    let (left_schema, right_schema) = (join.left().schema(), join.right().schema());
    if left_schema.fields().iter().any(|field| {
        let ty = field.data_type();
        ty.primitive_width().is_none()
            && !matches!(
                ty,
                DataType::Null | DataType::Boolean | DataType::FixedSizeBinary(_) | DataType::Utf8
            )
    }) {
        return false;
    }
    join.on().iter().all(|(l, r)| {
        let (Some(l), Some(r)) = (l.downcast_ref::<Column>(), r.downcast_ref::<Column>()) else {
            return false;
        };
        matches!(
            (l.data_type(&left_schema), r.data_type(&right_schema)),
            (Ok(lt), Ok(rt)) if lt == rt
        )
    })
}

fn collect_replicated_build_inputs(
    left: &Arc<dyn ExecutionPlan>,
    inputs: &[TaskInput],
) -> Option<Vec<BuildInputIdentity>> {
    let mut identities = Vec::new();
    let mut eligible = true;
    let _ = left.apply(|node| {
        if let Some(placeholder) = node.downcast_ref::<StageInputExec<usize>>() {
            let Some(identity) = inputs
                .get(*placeholder.input())
                .and_then(build_input_identity)
            else {
                eligible = false;
                return Ok(TreeNodeRecursion::Stop);
            };
            identities.push(identity);
        } else if node.children().is_empty() {
            // Require every leaf in the build subtree to be a replicated `StageInputExec`.
            eligible = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    (eligible && !identities.is_empty()).then_some(identities)
}

/// Scans `plan` BEFORE `rewrite_shuffle` (while [`StageInputExec`] placeholders are still
/// present) and records the [`PreparedBuildKey`] of every eligible `CollectLeft`
/// [`HashJoinExec`] by its deterministic pre-order `join_ordinal`.
pub(super) fn collect_eligible_prepared_builds(
    job_id: JobId,
    stage: usize,
    plan: &Arc<dyn ExecutionPlan>,
    inputs: &[TaskInput],
) -> HashMap<usize, PreparedBuildKey> {
    fn visit(
        job_id: JobId,
        stage: usize,
        node: &Arc<dyn ExecutionPlan>,
        inputs: &[TaskInput],
        next_ordinal: &mut usize,
        out: &mut HashMap<usize, PreparedBuildKey>,
    ) {
        if let Some(join) = node.downcast_ref::<HashJoinExec>() {
            let ordinal = *next_ordinal;
            *next_ordinal += 1;
            if is_prepared_build_eligible(join)
                && let Some(build_inputs) = collect_replicated_build_inputs(join.left(), inputs)
            {
                out.insert(
                    ordinal,
                    PreparedBuildKey {
                        job_id,
                        stage,
                        join_ordinal: ordinal,
                        inputs: build_inputs,
                    },
                );
                // Only recurse into `join.right()`; `join.left()` is evaluated once via
                // `prepare_build` and skipped during per-task probe execution.
                visit(job_id, stage, join.right(), inputs, next_ordinal, out);
                return;
            }
        }
        for child in node.children() {
            visit(job_id, stage, child, inputs, next_ordinal, out);
        }
    }

    let mut out = HashMap::new();
    let mut next_ordinal = 0;
    visit(job_id, stage, plan, inputs, &mut next_ordinal, &mut out);
    out
}

/// Attaches shared [`PreparedHashJoinBuild`] instances to eligible `CollectLeft`
/// [`HashJoinExec`] nodes in `plan` (after `rewrite_shuffle` has bound `ShuffleReadExec`).
pub(super) async fn attach_prepared_hash_builds(
    plan: Arc<dyn ExecutionPlan>,
    eligible: &HashMap<usize, PreparedBuildKey>,
    cache: &PreparedHashBuildCache,
    context: &Arc<TaskContext>,
) -> ExecutionResult<Arc<dyn ExecutionPlan>> {
    if eligible.is_empty() || cache.is_disabled() {
        return Ok(plan);
    }

    fn visit<'a>(
        node: Arc<dyn ExecutionPlan>,
        eligible: &'a HashMap<usize, PreparedBuildKey>,
        cache: &'a PreparedHashBuildCache,
        context: &'a Arc<TaskContext>,
        next_ordinal: &'a mut usize,
    ) -> futures::future::BoxFuture<'a, ExecutionResult<Arc<dyn ExecutionPlan>>> {
        Box::pin(async move {
            if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                let ordinal = *next_ordinal;
                *next_ordinal += 1;
                if let Some(key) = eligible.get(&ordinal) {
                    debug_assert!(is_prepared_build_eligible(join));
                    let prepared = cache.get_or_prepare(key.clone(), join, context).await?;
                    let left = Arc::clone(join.left());
                    let new_right = visit(
                        Arc::clone(join.right()),
                        eligible,
                        cache,
                        context,
                        next_ordinal,
                    )
                    .await?;
                    return Ok(join
                        .builder()
                        .with_new_children(vec![left, new_right])?
                        .with_prepared_build(prepared)
                        .build_exec()?);
                }
            }
            let children = node.children();
            if children.is_empty() {
                return Ok(node);
            }
            let mut new_children = Vec::with_capacity(children.len());
            let mut changed = false;
            for child in children {
                let updated =
                    visit(Arc::clone(child), eligible, cache, context, next_ordinal).await?;
                changed |= !Arc::ptr_eq(&updated, child);
                new_children.push(updated);
            }
            if changed {
                Ok(node.replace_children(
                    new_children,
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )?)
            } else {
                Ok(node)
            }
        })
    }

    let mut next_ordinal = 0;
    visit(plan, eligible, cache, context, &mut next_ordinal).await
}

#[expect(clippy::unwrap_used)]
#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use datafusion::arrow::array::{Int32Array, RecordBatch};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::catalog::memory::{DataSourceExec, MemorySourceConfig};
    use datafusion::common::NullEquality;
    use datafusion::execution::SendableRecordBatchStream;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
    use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion::physical_plan::memory::MemoryStream;
    use datafusion::physical_plan::{DisplayAs, DisplayFormatType, PlanProperties};
    use futures::TryStreamExt;

    use super::*;

    #[derive(Debug)]
    struct CountingBuildExec {
        batches: Option<Vec<RecordBatch>>,
        properties: Arc<PlanProperties>,
        executions: Arc<AtomicUsize>,
    }

    impl DisplayAs for CountingBuildExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "CountingBuildExec")
        }
    }

    impl ExecutionPlan for CountingBuildExec {
        fn name(&self) -> &str {
            "CountingBuildExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(
                &Arc<dyn PhysicalExpr>,
            ) -> datafusion::common::Result<TreeNodeRecursion>,
        ) -> datafusion::common::Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> datafusion::common::Result<SendableRecordBatchStream> {
            self.executions.fetch_add(1, Ordering::SeqCst);
            let Some(batches) = &self.batches else {
                return datafusion::common::internal_err!("injected build failure");
            };
            Ok(Box::pin(MemoryStream::try_new(
                batches.clone(),
                self.schema(),
                None,
            )?))
        }
    }

    fn kv_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("v", DataType::Int32, false),
        ]))
    }

    fn kv_batch(schema: &Arc<Schema>, keys: &[i32], vals: &[i32]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int32Array::from(keys.to_vec())),
                Arc::new(Int32Array::from(vals.to_vec())),
            ],
        )
        .unwrap()
    }

    fn single_partition_props(schema: &Arc<Schema>) -> Arc<PlanProperties> {
        Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ))
    }

    fn counting_exec(
        batches: Option<Vec<RecordBatch>>,
        properties: Arc<PlanProperties>,
        executions: Arc<AtomicUsize>,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(CountingBuildExec {
            batches,
            properties,
            executions,
        })
    }

    fn make_join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        join_type: JoinType,
    ) -> HashJoinExec {
        HashJoinExec::try_new(
            left,
            right,
            vec![(Arc::new(Column::new("k", 0)), Arc::new(Column::new("k", 0)))],
            None,
            &join_type,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap()
    }

    fn make_key(
        job_id: u64,
        stage: usize,
        join_ordinal: usize,
        inputs: Vec<BuildInputIdentity>,
    ) -> PreparedBuildKey {
        PreparedBuildKey {
            job_id: JobId::from(job_id),
            stage,
            join_ordinal,
            inputs,
        }
    }

    fn make_storage_key(
        job_id: u64,
        stage: usize,
        join_ordinal: usize,
        input_stage: usize,
    ) -> PreparedBuildKey {
        make_key(
            job_id,
            stage,
            join_ordinal,
            vec![BuildInputIdentity {
                stage: input_stage,
                locator: BuildLocatorIdentity::Storage(vec![(0, 0, 0)]),
            }],
        )
    }

    fn make_test_context() -> (Arc<TaskContext>, Arc<dyn MemoryPool>) {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(16 * 1024 * 1024));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool))
            .build_arc()
            .unwrap();
        (Arc::new(TaskContext::default().with_runtime(runtime)), pool)
    }

    async fn collect_rows(plan: &Arc<dyn ExecutionPlan>, context: Arc<TaskContext>) -> usize {
        plan.execute(0, context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .iter()
            .map(RecordBatch::num_rows)
            .sum()
    }

    fn storage_task_input(stage: usize, replicated: bool) -> TaskInput {
        TaskInput {
            stage,
            locator: Arc::new(TaskInputLocator::Storage {
                keys: vec![vec![TaskInputKey {
                    partition: 0,
                    attempt: 0,
                    channel: 0,
                }]],
            }),
            replicated,
        }
    }

    #[tokio::test]
    async fn shared_prepared_build_executes_build_once_across_concurrent_tasks_and_clears_on_close_job()
     {
        let schema = kv_schema();
        let build_batch = kv_batch(&schema, &[1, 2, 3, 4], &[10, 20, 30, 40]);
        let probe_batch = kv_batch(&schema, &[2, 4, 5], &[200, 400, 500]);
        let props = single_partition_props(&schema);
        let (context, pool) = make_test_context();

        let (build_execs, probe_execs) =
            (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let cache = PreparedHashBuildCache::new(PreparedHashBuildCacheOptions::default());
        let eligible = HashMap::from([(0usize, make_storage_key(1, 5, 0, 4))]);

        let futs = (0..8).map(|_| {
            let left = counting_exec(
                Some(vec![build_batch.clone()]),
                Arc::clone(&props),
                Arc::clone(&build_execs),
            );
            let right = counting_exec(
                Some(vec![probe_batch.clone()]),
                Arc::clone(&props),
                Arc::clone(&probe_execs),
            );
            let join: Arc<dyn ExecutionPlan> = Arc::new(make_join(left, right, JoinType::Inner));
            let (eligible, cache, context) = (&eligible, &cache, &context);
            async move {
                let plan = attach_prepared_hash_builds(join, eligible, cache, context)
                    .await
                    .unwrap();
                collect_rows(&plan, Arc::clone(context)).await
            }
        });

        assert_eq!(futures::future::join_all(futs).await, vec![2; 8]);
        assert_eq!(build_execs.load(Ordering::SeqCst), 1);
        assert_eq!(probe_execs.load(Ordering::SeqCst), 8);
        assert_eq!(cache.entry_count(), 1);
        assert!(pool.reserved() > 0);

        cache.close_job(JobId::from(1));
        assert_eq!((cache.entry_count(), pool.reserved()), (0, 0));
    }

    #[tokio::test]
    async fn trace_execution_plan_before_attach_prepared_build_succeeds() {
        use sail_telemetry::telemetry::global_metrics;
        use sail_telemetry::{TracingExecOptions, trace_execution_plan};

        let schema = kv_schema();
        let props = single_partition_props(&schema);
        let left = counting_exec(
            Some(vec![kv_batch(&schema, &[1, 2], &[10, 20])]),
            Arc::clone(&props),
            Arc::new(AtomicUsize::new(0)),
        );
        let right = counting_exec(
            Some(vec![kv_batch(&schema, &[2, 3], &[200, 300])]),
            props,
            Arc::new(AtomicUsize::new(0)),
        );
        let traced = trace_execution_plan(
            Arc::new(make_join(left, right, JoinType::Inner)),
            TracingExecOptions {
                metrics: global_metrics(),
                session_id: Some("session-1".to_string()),
                job_id: Some(1),
                stage: Some(4),
                attempt: Some(0),
                operator_id: None,
            },
        )
        .unwrap();

        let eligible = HashMap::from([(0usize, make_storage_key(1, 4, 0, 3))]);
        let cache = PreparedHashBuildCache::new(PreparedHashBuildCacheOptions::default());
        let (context, _pool) = make_test_context();

        let attached = attach_prepared_hash_builds(traced, &eligible, &cache, &context)
            .await
            .unwrap();
        assert_eq!(cache.entry_count(), 1);
        assert_eq!(collect_rows(&attached, context).await, 1);
    }

    #[tokio::test]
    async fn build_failure_cleans_up_cache_cell_for_subsequent_retry() {
        let props = single_partition_props(&kv_schema());
        let left = counting_exec(None, Arc::clone(&props), Arc::new(AtomicUsize::new(0)));
        let right = counting_exec(Some(vec![]), props, Arc::new(AtomicUsize::new(0)));
        let join = make_join(left, right, JoinType::Inner);

        let cache = PreparedHashBuildCache::new(PreparedHashBuildCacheOptions::default());
        let context = Arc::new(TaskContext::default());
        assert!(
            cache
                .get_or_prepare(make_storage_key(7, 2, 0, 1), &join, &context)
                .await
                .is_err()
        );
        assert_eq!((cache.entry_count(), cache.total_bytes()), (0, 0));
    }

    #[test]
    fn cache_eviction_and_stale_cell_guards_keep_total_bytes_consistent() {
        let cache = PreparedHashBuildCache::new(PreparedHashBuildCacheOptions {
            max_entry_bytes: 200,
            max_total_bytes: 256,
        });
        let (k0, k1, k2) = (
            make_key(1, 1, 0, vec![]),
            make_key(1, 1, 1, vec![]),
            make_key(1, 1, 2, vec![]),
        );

        let c0 = cache.get_or_create_cell(&k0);
        cache.record_size(k0.clone(), &c0, 150);
        assert_eq!((cache.entry_count(), cache.total_bytes()), (1, 150));

        // 150 + 150 > 256 -> k0 evicted.
        let c1 = cache.get_or_create_cell(&k1);
        cache.record_size(k1.clone(), &c1, 150);
        assert_eq!((cache.entry_count(), cache.total_bytes()), (1, 150));

        // Stale cell for k0 must NOT remove a newer cell inserted under k0.
        let c0_new = cache.get_or_create_cell(&k0);
        cache.record_size(k0.clone(), &c0_new, 50);
        cache.remove_key(&k0, &c0);
        assert_eq!((cache.entry_count(), cache.total_bytes()), (2, 200));

        // Inserting k2 (100) evicts oldest (k1, 150) leaving k0 + k2 = 150.
        let c2 = cache.get_or_create_cell(&k2);
        cache.record_size(k2.clone(), &c2, 100);
        assert_eq!((cache.entry_count(), cache.total_bytes()), (2, 150));

        cache.close_job(JobId::from(1));
        assert_eq!((cache.entry_count(), cache.total_bytes()), (0, 0));
    }

    #[tokio::test]
    async fn cache_limits_oversize_and_zero_disable() {
        let disabled_entry = PreparedHashBuildCache::new(PreparedHashBuildCacheOptions {
            max_entry_bytes: 0,
            max_total_bytes: 1024,
        });
        let disabled_total = PreparedHashBuildCache::new(PreparedHashBuildCacheOptions {
            max_entry_bytes: 1024,
            max_total_bytes: 0,
        });
        assert!(disabled_entry.is_disabled() && disabled_total.is_disabled());

        let tiny = PreparedHashBuildCache::new(PreparedHashBuildCacheOptions {
            max_entry_bytes: 200,
            max_total_bytes: 1,
        });
        assert!(!tiny.is_disabled());
        assert_eq!(tiny.effective_entry_cap(), 1);

        let schema = kv_schema();
        let props = single_partition_props(&schema);
        let left = counting_exec(
            Some(vec![kv_batch(&schema, &[1, 2], &[10, 20])]),
            Arc::clone(&props),
            Arc::new(AtomicUsize::new(0)),
        );
        let right = counting_exec(
            Some(vec![kv_batch(&schema, &[2], &[200])]),
            props,
            Arc::new(AtomicUsize::new(0)),
        );
        let join: Arc<dyn ExecutionPlan> = Arc::new(make_join(left, right, JoinType::Inner));
        let eligible = HashMap::from([(0usize, make_storage_key(1, 1, 0, 0))]);
        let (context, _pool) = make_test_context();

        // Disabled cache returns the exact same plan without attaching.
        let unchanged =
            attach_prepared_hash_builds(Arc::clone(&join), &eligible, &disabled_entry, &context)
                .await
                .unwrap();
        assert!(Arc::ptr_eq(&unchanged, &join));

        // Oversized build succeeds and returns results, but is not retained in the cache.
        let attached = attach_prepared_hash_builds(join, &eligible, &tiny, &context)
            .await
            .unwrap();
        assert_eq!((tiny.entry_count(), tiny.total_bytes()), (0, 0));
        assert_eq!(collect_rows(&attached, context).await, 1);
    }

    #[test]
    fn collect_eligible_prepared_builds_filters_and_orders_joins() {
        let schema = kv_schema();
        let props = single_partition_props(&schema);
        let si = |idx: usize| -> Arc<dyn ExecutionPlan> {
            Arc::new(StageInputExec::new(idx, Arc::clone(&props)))
        };
        let ds_leaf = || -> Arc<dyn ExecutionPlan> {
            DataSourceExec::from_data_source(
                MemorySourceConfig::try_new(&[vec![]], Arc::clone(&schema), None).unwrap(),
            )
        };
        let join = |l, r, ty| -> Arc<dyn ExecutionPlan> { Arc::new(make_join(l, r, ty)) };
        let rep = storage_task_input(2, true);
        let non_rep = storage_task_input(2, false);
        let shuffle_svc = TaskInput {
            stage: 2,
            locator: Arc::new(TaskInputLocator::ShuffleService {
                channels: vec![vec![0]],
            }),
            replicated: true,
        };

        let cases = [
            (
                "eligible inner",
                join(si(0), si(1), JoinType::Inner),
                vec![rep.clone(), non_rep.clone()],
                vec![0],
            ),
            (
                "non-inner",
                join(si(0), si(1), JoinType::Left),
                vec![rep.clone(), non_rep.clone()],
                vec![],
            ),
            (
                "data source leaf",
                join(ds_leaf(), si(1), JoinType::Inner),
                vec![rep.clone(), non_rep.clone()],
                vec![],
            ),
            (
                "non-replicated",
                join(si(0), si(1), JoinType::Inner),
                vec![non_rep.clone(), non_rep.clone()],
                vec![],
            ),
            (
                "shuffle service",
                join(si(0), si(1), JoinType::Inner),
                vec![shuffle_svc, non_rep.clone()],
                vec![],
            ),
            (
                "out-of-range input",
                join(si(5), si(1), JoinType::Inner),
                vec![rep.clone(), non_rep.clone()],
                vec![],
            ),
            (
                "nested probe join",
                join(si(0), join(si(0), si(1), JoinType::Inner), JoinType::Inner),
                vec![rep, non_rep],
                vec![0, 1],
            ),
        ];

        for (name, plan, inputs, expected) in cases {
            let mut got: Vec<usize> =
                collect_eligible_prepared_builds(JobId::from(1), 3, &plan, &inputs)
                    .into_keys()
                    .collect();
            got.sort_unstable();
            assert_eq!(got, expected, "case failed: {name}");
        }
    }
}
