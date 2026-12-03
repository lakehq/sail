// SPDX-License-Identifier: Apache-2.0

//! End-to-end Local-mode verification of:
//! 1. Optimizer timing convergence (cluster & partition topology rules before `PostFilterPushdown`)
//! 2. Sail custom physical operators (`ExplicitRepartitionExec`, `CoalesceExec`,
//!    `KeyDistributionExec`, `SortPreservingMergeExec`, `RangeRepartitionExec` cycle-free
//!    sampling, and `SharedCteExec` / `SharedCteScanExec` 1-consumer & multi-consumer `OR` / cycle
//!    interception)
//! 3. Delta Lake distributed scan (`DeltaLogReplayExec` + `DeltaScanByAddsExec`) two-tier pruning
//!    (Tier 1 zero-I/O whole-file skip + Tier 2 RowGroup/RowFilter + DV `ParquetRowSelection`)
//! 4. Iceberg distributed scan (`IcebergManifestScanExec` / `IcebergFileTasksExec` ->
//!    `IcebergScanByDataFilesExec` + `IcebergDeleteApplyExec` MoR Position & Equality Deletes)
//!    two-tier pruning.

#![expect(clippy::unwrap_used)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinType, NullEquality, Statistics};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::object_store::ObjectStoreUrl;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::Operator;
use datafusion::parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
use datafusion::physical_expr::expressions::{BinaryExpr, Column, DynamicFilterPhysicalExpr, lit};
use datafusion::physical_expr::{LexOrdering, Partitioning, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;
use datafusion_common::stats::Precision;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use sail_common_datafusion::datasource::DataSourceRegistry;
use sail_common_datafusion::session::activity::ActivityTracker;
use sail_common_datafusion::session::parquet::ParquetWriteConfig;
use sail_common_datafusion::session::repartition::RepartitionBufferConfig;
use sail_common_datafusion::session::shared_cte::SharedCteConfig;
use sail_common_datafusion::session::shuffle::ShuffleWriteConfig;
use sail_data_source::formats::parquet::ParquetDataSource;
use sail_delta_lake::DeltaLakeSource;
use sail_delta_lake::deletion_vector::{DeletionVectorBitmap, write_deletion_vector};
use sail_delta_lake::physical_plan::{DeltaLogReplayExec, DeltaScanByAddsExec};
use sail_iceberg::IcebergLakeSource;
use sail_iceberg::datasource::pruning::DataFilePruneMeta;
use sail_iceberg::io::StoreContext;
use sail_iceberg::physical_plan::file_tasks_exec::{IcebergFileTask, IdentityPartitionDefaults};
use sail_iceberg::physical_plan::manifest_scan_exec::ManifestPruning;
use sail_iceberg::physical_plan::{
    IcebergDeleteApplyExec, IcebergDiscoveryExec, IcebergFileTasksExec, IcebergManifestScanExec,
    IcebergScanByDataFilesExec,
};
use sail_iceberg::spec::delete_index::{EqualityDeleteFile, PositionDeleteFile};
use sail_iceberg::spec::manifest::{
    DataFile, DataFileFormat, ManifestMetadata, ManifestWriterBuilder,
};
use sail_iceberg::spec::manifest_list::{ManifestListWriteContext, ManifestListWriter};
use sail_iceberg::spec::snapshots::{Operation, SnapshotBuilder, Summary};
use sail_iceberg::spec::types::{
    Datum, NestedField, PrimitiveLiteral, PrimitiveType, Type as IcebergType,
};
use sail_iceberg::spec::{
    FormatVersion, ManifestContentType, PartitionSpec, Schema as IcebergSchema,
};
use sail_physical_optimizer::{
    PhysicalOptimizerOptions, PostFilterPushdown, PreFilterPushdown, get_physical_optimizers,
};
use sail_physical_plan::coalesce::CoalesceExec;
use sail_physical_plan::key_distribution::KeyDistributionExec;
use sail_physical_plan::range_repartition::{RangeRepartitionExec, RangeSample};
use sail_physical_plan::range_sample::RangePartitionSampleExec;
use sail_physical_plan::repartition::ExplicitRepartitionExec;
use sail_physical_plan::shared_cte::{SharedCte, SharedCteExec, SharedCteScanExec, share_ctes};
use sail_plan::config::PlanConfig;
use sail_plan::resolver::PlanResolver;
use sail_sql_analyzer::parser::parse_one_statement;
use sail_sql_analyzer::statement::from_ast_statement;
use url::Url;

use super::create_session;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Wrapper around `InMemory` recording every object-store read request (`get_opts`, including
/// `get_ranges` and `head` which delegate to `get_opts`) so tests can prove Tier 1 metadata
/// pruning performs **zero** Parquet I/O on skipped files.
#[derive(Debug)]
struct CountingObjectStore {
    inner: Arc<InMemory>,
    reads: Mutex<HashMap<String, usize>>,
}

impl CountingObjectStore {
    fn new() -> Self {
        Self {
            inner: Arc::new(InMemory::new()),
            reads: Mutex::new(HashMap::new()),
        }
    }

    fn record_read(&self, location: &ObjectPath) {
        let mut guard = self.reads.lock().unwrap();
        *guard.entry(location.to_string()).or_insert(0) += 1;
    }

    fn clear_reads(&self) {
        self.reads.lock().unwrap().clear();
    }

    fn read_count(&self, path_substring: &str) -> usize {
        self.reads
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, _)| k.contains(path_substring))
            .map(|(_, v)| *v)
            .sum()
    }

    fn inner(&self) -> &Arc<InMemory> {
        &self.inner
    }
}

impl std::fmt::Display for CountingObjectStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingObjectStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for CountingObjectStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.record_read(location);
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        let inner = Arc::clone(&self.inner);
        locations
            .then(move |loc| {
                let inner = Arc::clone(&inner);
                async move {
                    let loc = loc?;
                    inner.delete(&loc).await?;
                    Ok(loc)
                }
            })
            .boxed()
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn plan_has_dynamic_filter(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let mut found = false;
    let _ = plan.apply(|node| {
        let _ = node.apply_expressions(&mut |expr| {
            let _ = expr.apply(|e| {
                if e.is::<DynamicFilterPhysicalExpr>() {
                    found = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            });
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        });
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    found
}

fn create_lakehouse_session(
    cluster: bool,
    share_ctes: bool,
) -> Result<(SessionContext, Arc<CountingObjectStore>), Box<dyn std::error::Error>> {
    let base = create_session()?;
    let state = SessionStateBuilder::new_from_existing(base.state())
        .with_analyzer_rules(crate::optimizer::default_analyzer_rules())
        .with_optimizer_rules(crate::optimizer::default_optimizer_rules())
        .with_physical_optimizer_rules(get_physical_optimizers(PhysicalOptimizerOptions {
            enable_join_reorder: true,
            cluster,
            ..Default::default()
        }))
        .build();
    let session = SessionContext::new_with_state(state);
    let counting_store = Arc::new(CountingObjectStore::new());
    session.runtime_env().register_object_store(
        ObjectStoreUrl::parse("memory:///")?.as_ref(),
        Arc::clone(&counting_store) as Arc<dyn ObjectStore>,
    );
    let registry = DataSourceRegistry::new();
    registry.register_data_source(Arc::new(ParquetDataSource::default()))?;
    registry.register_data_source(Arc::new(DeltaLakeSource))?;
    registry.register_data_source(Arc::new(IcebergLakeSource))?;
    {
        let state_ref = session.state_ref();
        let mut guard = state_ref.write();
        guard.config_mut().set_extension(Arc::new(registry));
        guard
            .config_mut()
            .set_extension(Arc::new(ActivityTracker::new()));
        guard
            .config_mut()
            .set_extension(Arc::new(RepartitionBufferConfig::new(8)));
        guard
            .config_mut()
            .set_extension(Arc::new(ShuffleWriteConfig::new(64 * 1024)));
        guard.config_mut().set_extension(Arc::new(
            ParquetWriteConfig::new(std::num::NonZeroUsize::new(16).unwrap())
                .with_single_writer_task(true),
        ));
        guard
            .config_mut()
            .set_extension(Arc::new(SharedCteConfig::new(share_ctes)));
        guard.config_mut().set_extension(Arc::new(
            sail_delta_lake::session_extension::DeltaTableCache::default(),
        ));
    }
    Ok((session, counting_store))
}

async fn exec_sql(session: &SessionContext, sql: &str) -> TestResult<Vec<RecordBatch>> {
    let resolver = PlanResolver::new(session, Arc::new(PlanConfig::default())).with_shared_ctes();
    let ast = parse_one_statement(sql)?;
    let spec_plan = from_ast_statement(ast)?;
    let logical = Box::pin(resolver.resolve_named_plan(spec_plan)).await?.plan;
    let physical = Box::pin(super::plan_shared_ctes(session, logical)).await?;
    Ok(Box::pin(collect(physical, session.task_ctx())).await?)
}

async fn build_physical_for_sql(
    session: &SessionContext,
    sql: &str,
) -> TestResult<Arc<dyn ExecutionPlan>> {
    let resolver = PlanResolver::new(session, Arc::new(PlanConfig::default())).with_shared_ctes();
    let ast = parse_one_statement(sql)?;
    let spec_plan = from_ast_statement(ast)?;
    let logical = Box::pin(resolver.resolve_named_plan(spec_plan)).await?.plan;
    Box::pin(super::plan_shared_ctes(session, logical)).await
}

fn write_parquet_bytes(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    max_row_group_rows: usize,
) -> TestResult<Vec<u8>> {
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(max_row_group_rows))
        .set_data_page_row_count_limit(16)
        .set_write_batch_size(16)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, Arc::clone(schema), Some(props))?;
    for b in batches {
        writer.write(b)?;
    }
    writer.close()?;
    Ok(buf)
}

fn sum_metric_across_plan(plan: &Arc<dyn ExecutionPlan>, metric_name: &str) -> usize {
    use datafusion::physical_plan::metrics::MetricValue;

    let mut total = 0usize;
    let _ = plan.apply(|node| {
        if let Some(metrics) = node.metrics()
            && let Some(val) = metrics.sum_by_name(metric_name)
        {
            total += match val {
                MetricValue::PruningMetrics {
                    pruning_metrics, ..
                } => pruning_metrics.pruned(),
                other => other.as_usize(),
            };
        }
        Ok(TreeNodeRecursion::Continue)
    });
    total
}

#[test]
fn test_optimizer_topology_normalization_precedes_post_filter_pushdown() -> TestResult {
    let rules = get_physical_optimizers(PhysicalOptimizerOptions {
        cluster: true,
        ..Default::default()
    });
    let names: Vec<&str> = rules.iter().map(|r| r.name()).collect();
    let post_idx = names
        .iter()
        .position(|&n| n == "FilterPushdown(Post)")
        .ok_or("missing PostFilterPushdown")?;
    for topology_rule in [
        "KeepPartitionSensitiveInputs",
        "RemoveSatisfiedKeyDistribution",
        "RewriteExplicitRepartition",
        "RewriteCollectLeftHashJoin",
        "NormalizeClusterTopology",
        "EnforceBarrierPartitioning",
    ] {
        let idx = names
            .iter()
            .position(|&n| n == topology_rule)
            .ok_or_else(|| format!("missing {topology_rule}"))?;
        assert!(
            idx < post_idx,
            "expected {topology_rule} ({idx}) to run before FilterPushdown(Post) ({post_idx})"
        );
    }

    // Verify end-to-end on a Left Join in cluster mode: `CollectLeft` with unmatched build rows
    // is normalized to `Partitioned` BEFORE `PostFilterPushdown`, and `PostFilterPushdown` still
    // pushes the dynamic filter into the probe Parquet scan!
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async {
        let (session, store) = create_lakehouse_session(true, true)?;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let probe_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(0..100))],
        )?;
        let bytes = write_parquet_bytes(&schema, &[probe_batch], 50)?;
        let len = bytes.len() as u64;
        store
            .inner()
            .put(&ObjectPath::from("probe.parquet"), bytes.into())
            .await?;

        let build_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![10, 20]))],
        )?;
        let build: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![build_batch]], Arc::clone(&schema), None)?;
        let probe_cfg = FileScanConfigBuilder::new(
            ObjectStoreUrl::parse("memory:///")?,
            Arc::new(ParquetSource::new(Arc::clone(&schema))),
        )
        .with_file_groups(vec![
            FileGroup::from(vec![PartitionedFile::new("probe.parquet", len)]),
            FileGroup::from(vec![]),
        ])
        .build();
        let probe: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(probe_cfg);

        let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            build,
            probe,
            vec![(
                Arc::new(Column::new("id", 0)),
                Arc::new(Column::new("id", 0)),
            )],
            None,
            &JoinType::Left,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?);

        let config = session.state().config_options().clone();
        let mut optimized = join;
        for rule in &rules {
            optimized = rule.optimize(optimized, &config)?;
        }

        let mut saw_partitioned_join = false;
        let mut probe_has_dyn_filter = false;
        optimized.apply(|node| {
            if let Some(hj) = node.downcast_ref::<HashJoinExec>() {
                saw_partitioned_join = hj.mode == PartitionMode::Partitioned;
                probe_has_dyn_filter = plan_has_dynamic_filter(&hj.right);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert!(
            saw_partitioned_join,
            "expected CollectLeft Left Join to normalize to Partitioned"
        );
        assert!(
            probe_has_dyn_filter,
            "expected PostFilterPushdown to push dynamic filter into probe scan"
        );
        Ok::<_, Box<dyn std::error::Error>>(())
    })?;
    Ok(())
}

#[tokio::test]
async fn test_custom_operators_filter_pushdown_and_range_repartition_cycle_prevention() -> TestResult
{
    use datafusion::physical_optimizer::PhysicalOptimizerRule;

    let (session, store) = create_lakehouse_session(false, true)?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..200)),
            Arc::new(Int64Array::from_iter_values((0..200).map(|x| x * 10))),
        ],
    )?;
    let bytes = write_parquet_bytes(&schema, &[batch], 50)?;
    let file_len = bytes.len() as u64;
    store
        .inner()
        .put(&ObjectPath::from("ops.parquet"), bytes.into())
        .await?;

    let make_parquet_scan = || -> TestResult<Arc<dyn ExecutionPlan>> {
        let cfg = FileScanConfigBuilder::new(
            ObjectStoreUrl::parse("memory:///")?,
            Arc::new(ParquetSource::new(Arc::clone(&schema))),
        )
        .with_file_groups(vec![FileGroup::from(vec![PartitionedFile::new(
            "ops.parquet",
            file_len,
        )])])
        .build();
        Ok(DataSourceExec::from_data_source(cfg))
    };

    let make_join_above = |probe: Arc<dyn ExecutionPlan>| -> TestResult<Arc<dyn ExecutionPlan>> {
        let dim_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let dim_batch = RecordBatch::try_new(
            Arc::clone(&dim_schema),
            vec![Arc::new(Int64Array::from(vec![160, 170]))],
        )?;
        let build: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![dim_batch]], dim_schema, None)?;
        Ok(Arc::new(HashJoinExec::try_new(
            build,
            probe,
            vec![(
                Arc::new(Column::new("k", 0)),
                Arc::new(Column::new("id", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?))
    };

    let cfg_arc = Arc::clone(session.state().config_options());
    let cfg = cfg_arc.as_ref();

    // 1. ExplicitRepartitionExec: blocks Pre static FilterExec, passes Post dynamic filter!
    {
        let explicit: Arc<dyn ExecutionPlan> = Arc::new(ExplicitRepartitionExec::new(
            make_parquet_scan()?,
            Partitioning::RoundRobinBatch(2),
        ));
        let static_pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 0)),
            Operator::Eq,
            lit(160i64),
        ));
        let pre_plan: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(static_pred, Arc::clone(&explicit))?);
        let after_pre = PreFilterPushdown.optimize(pre_plan, cfg)?;
        assert!(
            after_pre.is::<FilterExec>(),
            "ExplicitRepartitionExec must retain Pre static FilterExec above it"
        );

        let post_plan = PostFilterPushdown.optimize(make_join_above(explicit)?, cfg)?;
        let hj = post_plan.downcast_ref::<HashJoinExec>().unwrap();
        let explicit_after = hj.right.downcast_ref::<ExplicitRepartitionExec>().unwrap();
        assert!(
            plan_has_dynamic_filter(explicit_after.input()),
            "ExplicitRepartitionExec must pass Post dynamic filters down to child scan"
        );
    }

    // 2. CoalesceExec + KeyDistributionExec: pass filters unconditionally!
    {
        let coalesce: Arc<dyn ExecutionPlan> = Arc::new(CoalesceExec::new(make_parquet_scan()?, 1));
        let key_dist: Arc<dyn ExecutionPlan> = Arc::new(KeyDistributionExec::new(
            coalesce,
            vec![Arc::new(Column::new("id", 0))],
            1,
        ));
        let post_plan = PostFilterPushdown.optimize(make_join_above(key_dist)?, cfg)?;
        let hj = post_plan.downcast_ref::<HashJoinExec>().unwrap();
        let kd = hj.right.downcast_ref::<KeyDistributionExec>().unwrap();
        let coal = kd.input().downcast_ref::<CoalesceExec>().unwrap();
        assert!(
            plan_has_dynamic_filter(coal.input()),
            "KeyDistributionExec -> CoalesceExec must pass filters down to child scan"
        );
    }

    // 3. SortPreservingMergeExec: passes when fetch=None, blocks when fetch=Some!
    {
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::new(
            Column::new("id", 0),
        ))])
        .unwrap();
        let make_sorted = || -> TestResult<Arc<dyn ExecutionPlan>> {
            let rep: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
                make_parquet_scan()?,
                Partitioning::RoundRobinBatch(2),
            )?);
            Ok(Arc::new(
                SortExec::new(ordering.clone(), rep).with_preserve_partitioning(true),
            ))
        };

        let spm_no_fetch: Arc<dyn ExecutionPlan> = Arc::new(SortPreservingMergeExec::new(
            ordering.clone(),
            make_sorted()?,
        ));
        let pushed = PostFilterPushdown.optimize(make_join_above(spm_no_fetch)?, cfg)?;
        let hj = pushed.downcast_ref::<HashJoinExec>().unwrap();
        let spm = hj.right.downcast_ref::<SortPreservingMergeExec>().unwrap();
        assert!(
            plan_has_dynamic_filter(spm.input()),
            "SortPreservingMergeExec(fetch=None) must pass dynamic filters down"
        );

        let spm_with_fetch: Arc<dyn ExecutionPlan> = Arc::new(
            SortPreservingMergeExec::new(ordering.clone(), make_sorted()?).with_fetch(Some(5)),
        );
        let blocked = PostFilterPushdown.optimize(make_join_above(spm_with_fetch)?, cfg)?;
        let hj = blocked.downcast_ref::<HashJoinExec>().unwrap();
        let spm = hj.right.downcast_ref::<SortPreservingMergeExec>().unwrap();
        assert!(
            !plan_has_dynamic_filter(spm.input()),
            "SortPreservingMergeExec(fetch=Some) must NOT push filters below its fetch boundary"
        );
    }

    // 4. RangeRepartitionExec: pushes Post dynamic filter to `input()`, NEVER to `sample()`,
    //    and executes + prunes RowGroups in Local mode without deadlock!
    {
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::new(
            Column::new("id", 0),
        ))])
        .unwrap();
        let main_scan = make_parquet_scan()?;
        let sample_keys: Arc<dyn ExecutionPlan> = Arc::new(
            datafusion::physical_plan::projection::ProjectionExec::try_new(
                vec![(Arc::new(Column::new("id", 0)) as _, "id".to_string())],
                make_parquet_scan()?,
            )?,
        );
        let part_sample = Arc::new(RangePartitionSampleExec::try_new(sample_keys, 20)?);
        let sample = Arc::new(RangeSample::try_new(
            part_sample,
            20.0,
            ordering.iter().map(|e| e.options).collect(),
            2,
        )?);
        let range_rep: Arc<dyn ExecutionPlan> =
            Arc::new(RangeRepartitionExec::try_new(main_scan, sample, ordering)?);
        let joined = make_join_above(range_rep)?;
        let optimized = PostFilterPushdown.optimize(joined, cfg)?;

        let hj = optimized.downcast_ref::<HashJoinExec>().unwrap();
        let rr = hj.right.downcast_ref::<RangeRepartitionExec>().unwrap();
        assert!(
            plan_has_dynamic_filter(rr.input()),
            "RangeRepartitionExec must push Post dynamic filter to main input()"
        );
        assert!(
            !plan_has_dynamic_filter(&rr.sample().plan()),
            "RangeSample plan must NEVER wait on downstream dynamic filter"
        );
        assert!(
            !plan_has_dynamic_filter(rr.sample().resample_input()),
            "RangeSample resample_input must NEVER wait on downstream dynamic filter"
        );

        // Execute end-to-end in Local mode and verify exact rows AND RowGroup pruning on input()!
        let batches = collect(Arc::clone(&optimized), session.task_ctx()).await?;
        let mut ids: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                b.column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        ids.sort();
        assert_eq!(ids, vec![160, 170]);
        assert!(
            sum_metric_across_plan(rr.input(), "row_groups_pruned_statistics") >= 3,
            "expected at least 3 of 4 RowGroups pruned on RangeRepartitionExec::input()"
        );
    }

    Ok(())
}

#[tokio::test]
async fn test_shared_cte_single_and_multi_consumer_dynamic_filter_pushdown() -> TestResult {
    use datafusion::physical_optimizer::PhysicalOptimizerRule;

    let (session, store) = create_lakehouse_session(false, true)?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    for (file_idx, start) in [(0, 0i64), (1, 100), (2, 200), (3, 300)] {
        let b = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(start..(start + 50))),
                Arc::new(Int64Array::from_iter_values(
                    (start..(start + 50)).map(|x| x * 2),
                )),
            ],
        )?;
        let bytes = write_parquet_bytes(&schema, &[b], 25)?;
        store
            .inner()
            .put(
                &ObjectPath::from(format!("cte/f{file_idx}.parquet")),
                bytes.into(),
            )
            .await?;
    }

    let make_cte_body = || -> TestResult<Arc<dyn ExecutionPlan>> {
        let mut groups = Vec::new();
        for i in 0..4 {
            let meta = futures::executor::block_on(
                store
                    .inner()
                    .head(&ObjectPath::from(format!("cte/f{i}.parquet"))),
            )?;
            groups.push(PartitionedFile::new(format!("cte/f{i}.parquet"), meta.size));
        }
        let cfg = FileScanConfigBuilder::new(
            ObjectStoreUrl::parse("memory:///")?,
            Arc::new(ParquetSource::new(Arc::clone(&schema))),
        )
        .with_file_groups(vec![FileGroup::from(groups)])
        .build();
        Ok(DataSourceExec::from_data_source(cfg))
    };

    let make_dim = |vals: Vec<i64>| -> TestResult<Arc<dyn ExecutionPlan>> {
        let dim_schema = Arc::new(Schema::new(vec![Field::new("dk", DataType::Int64, false)]));
        let b = RecordBatch::try_new(
            Arc::clone(&dim_schema),
            vec![Arc::new(Int64Array::from(vals))],
        )?;
        Ok(MemorySourceConfig::try_new_exec(
            &[vec![b]],
            dim_schema,
            None,
        )?)
    };

    let cfg_arc = Arc::clone(session.state().config_options());
    let cfg = cfg_arc.as_ref();

    // Case 1: Single consumer -> pushes DynamicFilter straight into CTE body!
    {
        let body = make_cte_body()?;
        let cte = Arc::new(SharedCte::new(
            1,
            "c".to_string(),
            Partitioning::UnknownPartitioning(1),
        ));
        let scan: Arc<dyn ExecutionPlan> = Arc::new(SharedCteScanExec::new(
            Arc::clone(&cte),
            Arc::clone(&schema),
            &Statistics::new_unknown(&schema),
            None,
        ));
        let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            make_dim(vec![110])?,
            scan,
            vec![(
                Arc::new(Column::new("dk", 0)),
                Arc::new(Column::new("k", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let shared: Arc<dyn ExecutionPlan> = Arc::new(SharedCteExec::new(join, vec![(cte, body)]));
        let optimized = PostFilterPushdown.optimize(shared, cfg)?;
        let shared_after = optimized.downcast_ref::<SharedCteExec>().unwrap();
        assert!(
            plan_has_dynamic_filter(&shared_after.ctes()[0].1),
            "1-consumer SharedCteExec must push dynamic filter straight into CTE body"
        );
        let batches = collect(optimized, session.task_ctx()).await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    }

    // Case 2: Multi-consumer on the SAME column (`k`), no cycle -> pushes `(DF_1 OR DF_2)` disjunction
    //         into CTE body, skipping untouched RowGroups/files!
    {
        let body = make_cte_body()?;
        let cte = Arc::new(SharedCte::new(
            1,
            "c".to_string(),
            Partitioning::UnknownPartitioning(1),
        ));
        let scan1: Arc<dyn ExecutionPlan> = Arc::new(SharedCteScanExec::new(
            Arc::clone(&cte),
            Arc::clone(&schema),
            &Statistics::new_unknown(&schema),
            None,
        ));
        let scan2: Arc<dyn ExecutionPlan> = Arc::new(SharedCteScanExec::new(
            Arc::clone(&cte),
            Arc::clone(&schema),
            &Statistics::new_unknown(&schema),
            None,
        ));
        let j1: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            make_dim(vec![110])?,
            scan1,
            vec![(
                Arc::new(Column::new("dk", 0)),
                Arc::new(Column::new("k", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let j2: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            make_dim(vec![310])?,
            scan2,
            vec![(
                Arc::new(Column::new("dk", 0)),
                Arc::new(Column::new("k", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let union: Arc<dyn ExecutionPlan> = UnionExec::try_new(vec![j1, j2])?;
        let coalesced: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(union));
        let shared: Arc<dyn ExecutionPlan> = share_ctes(coalesced, vec![(cte, body)])?;
        let optimized = PostFilterPushdown.optimize(shared, cfg)?;
        let shared_after = optimized.downcast_ref::<SharedCteExec>().unwrap();
        let pushed_body = &shared_after.ctes()[0].1;
        assert!(
            plan_has_dynamic_filter(pushed_body),
            "Multi-consumer same-column SharedCteExec must push (DF_1 OR DF_2) into CTE body"
        );

        let batches = collect(Arc::clone(&optimized), session.task_ctx()).await?;
        let mut ks: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                b.column_by_name("k")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        ks.sort();
        assert_eq!(ks, vec![110, 310]);
        assert!(
            sum_metric_across_plan(pushed_body, "row_groups_pruned_statistics") >= 4,
            "expected (DF_1 OR DF_2) inside CTE body to prune untouched RowGroups"
        );
    }

    // Case 3: Multi-consumer on DIFFERENT columns (`k` vs `v`) -> NOT pushed into CTE body;
    //         safely intercepted at each `SharedCteScanExec`!
    {
        let body = make_cte_body()?;
        let cte = Arc::new(SharedCte::new(
            1,
            "c".to_string(),
            Partitioning::UnknownPartitioning(1),
        ));
        let scan1: Arc<dyn ExecutionPlan> = Arc::new(SharedCteScanExec::new(
            Arc::clone(&cte),
            Arc::clone(&schema),
            &Statistics::new_unknown(&schema),
            None,
        ));
        let scan2: Arc<dyn ExecutionPlan> = Arc::new(SharedCteScanExec::new(
            Arc::clone(&cte),
            Arc::clone(&schema),
            &Statistics::new_unknown(&schema),
            None,
        ));
        let j1: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            make_dim(vec![10])?,
            scan1,
            vec![(
                Arc::new(Column::new("dk", 0)),
                Arc::new(Column::new("k", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let j2: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            make_dim(vec![620])?, // matches v = 620 (k = 310)
            scan2,
            vec![(
                Arc::new(Column::new("dk", 0)),
                Arc::new(Column::new("v", 1)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let union: Arc<dyn ExecutionPlan> = UnionExec::try_new(vec![j1, j2])?;
        let coalesced: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(union));
        let shared: Arc<dyn ExecutionPlan> = share_ctes(coalesced, vec![(cte, body)])?;
        let optimized = PostFilterPushdown.optimize(shared, cfg)?;
        let shared_after = optimized.downcast_ref::<SharedCteExec>().unwrap();
        assert!(
            !plan_has_dynamic_filter(&shared_after.ctes()[0].1),
            "Multi-consumer different-column filters must NOT push into CTE body"
        );
        assert!(
            plan_has_dynamic_filter(shared_after.input()),
            "Each SharedCteScanExec must intercept its own dynamic filter"
        );

        let batches = collect(optimized, session.task_ctx()).await?;
        let mut ks: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                b.column_by_name("k")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        ks.sort();
        assert_eq!(ks, vec![10, 310]);
    }

    // Case 4: Self-join Producer topological cycle -> build side reads CTE, so probe dynamic filter
    //         depends on CTE Producer! Must NOT push into CTE body (no deadlock!), intercepted at scan!
    {
        let body = make_cte_body()?;
        let cte = Arc::new(SharedCte::new(
            1,
            "c".to_string(),
            Partitioning::UnknownPartitioning(1),
        ));
        let build_scan: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("k", 0)),
                Operator::Eq,
                lit(205i64),
            )),
            Arc::new(SharedCteScanExec::new(
                Arc::clone(&cte),
                Arc::clone(&schema),
                &Statistics::new_unknown(&schema),
                None,
            )),
        )?);
        let probe_scan: Arc<dyn ExecutionPlan> = Arc::new(SharedCteScanExec::new(
            Arc::clone(&cte),
            Arc::clone(&schema),
            &Statistics::new_unknown(&schema),
            None,
        ));
        let self_join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            build_scan,
            probe_scan,
            vec![(Arc::new(Column::new("k", 0)), Arc::new(Column::new("k", 0)))],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let shared: Arc<dyn ExecutionPlan> = share_ctes(self_join, vec![(cte, body)])?;
        let optimized = PostFilterPushdown.optimize(shared, cfg)?;
        let shared_after = optimized.downcast_ref::<SharedCteExec>().unwrap();
        assert!(
            !plan_has_dynamic_filter(&shared_after.ctes()[0].1),
            "Self-join cycle must NOT push dynamic filter into CTE Producer body"
        );
        let batches = collect(optimized, session.task_ctx()).await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    }

    Ok(())
}

#[test]
fn test_delta_scan_by_adds_two_tier_pruning_and_dv_selection_in_local_mode() -> Result<(), String> {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?
                .block_on(delta_scan_by_adds_two_tier_pruning_and_dv_selection_inner())
                .map_err(|e| e.to_string())
        })
        .map_err(|e| e.to_string())?
        .join()
        .unwrap_or_else(|e| std::panic::resume_unwind(e))
}

async fn delta_scan_by_adds_two_tier_pruning_and_dv_selection_inner() -> TestResult {
    let (session, store) = create_lakehouse_session(false, true)?;

    exec_sql(
        &session,
        "CREATE TABLE delta_fact (id BIGINT, val STRING, p INT) USING delta PARTITIONED BY (p) LOCATION 'memory:///delta_fact/'",
    )
    .await?;
    exec_sql(
        &session,
        "INSERT INTO delta_fact SELECT id, concat('v_', cast(id as string)), 0 FROM range(0, 50)",
    )
    .await?;
    exec_sql(
        &session,
        "INSERT INTO delta_fact SELECT id, concat('v_', cast(id as string)), 1 FROM range(1000, 1200)",
    )
    .await?;
    exec_sql(
        &session,
        "INSERT INTO delta_fact SELECT id, concat('v_', cast(id as string)), 2 FROM range(2000, 2050)",
    )
    .await?;
    exec_sql(
        &session,
        "CREATE TABLE delta_dim (did BIGINT) USING parquet LOCATION 'memory:///delta_dim/'",
    )
    .await?;
    exec_sql(&session, "INSERT INTO delta_dim VALUES (1150), (1160)").await?;
    exec_sql(
        &session,
        "CREATE TABLE delta_fact_lazy USING delta OPTIONS ('metadataAsDataRead' = 'true') LOCATION 'memory:///delta_fact/'",
    )
    .await?;

    // Verify TopK dynamic filter pushdown reaches DeltaScanByAddsExec + DeltaLogReplayExec too!
    let topk_plan = build_physical_for_sql(
        &session,
        "SELECT id FROM delta_fact_lazy ORDER BY id DESC LIMIT 2",
    )
    .await?;
    let mut saw_topk_scan_filter = false;
    topk_plan.apply(|node| {
        if let Some(scan) = node.downcast_ref::<DeltaScanByAddsExec>() {
            saw_topk_scan_filter = scan.pushdown_filter().is_some();
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert!(
        saw_topk_scan_filter,
        "TopK dynamic filter must reach DeltaScanByAddsExec"
    );

    // Find Parquet data files in p=0 and p=2 and DELETE them from InMemory!
    // If Tier 1 skips them via Add JSON stats (`minValues`/`maxValues` on `id`), not even
    // a Parquet footer read (`get_range`/`head`) will touch p=0 or p=2!
    let mut p0_p2_files = Vec::new();
    let mut list_stream = store.inner().list(Some(&ObjectPath::from("delta_fact")));
    while let Some(meta) = futures::TryStreamExt::try_next(&mut list_stream).await? {
        let p = meta.location.to_string();
        if p.ends_with(".parquet") && (p.contains("p=0/") || p.contains("p=2/")) {
            p0_p2_files.push(meta.location);
        }
    }
    assert_eq!(p0_p2_files.len(), 2, "expected data files in p=0 and p=2");
    for loc in &p0_p2_files {
        store.inner().delete(loc).await?;
    }
    store.clear_reads();

    // 1. Join on `id` alone (`metadataAsDataRead = true` -> `DeltaLogReplayExec -> DeltaScanByAddsExec`)!
    //    Predicate is on non-partition column `id` (`1150, 1160`), so Tier 1 uses JSON
    //    `minValues`/`maxValues` from Delta Add actions AND propagates `LogReplayPruning` to `DeltaLogReplayExec`!
    let join_sql = "
        SELECT f.id, f.val
        FROM delta_fact_lazy f
        JOIN delta_dim d ON f.id = d.did
        ORDER BY f.id
    ";
    let physical = build_physical_for_sql(&session, join_sql).await?;

    let mut saw_scan_by_adds_filter = false;
    let mut saw_log_replay_pruning = false;
    physical.apply(|node| {
        if let Some(scan) = node.downcast_ref::<DeltaScanByAddsExec>() {
            saw_scan_by_adds_filter = scan.pushdown_filter().is_some();
        }
        if let Some(replay) = node.downcast_ref::<DeltaLogReplayExec>() {
            saw_log_replay_pruning = replay.pruning().is_some();
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert!(
        saw_scan_by_adds_filter,
        "DeltaScanByAddsExec must receive Join dynamic filter"
    );
    assert!(
        saw_log_replay_pruning,
        "DeltaLogReplayExec must receive LogReplayPruning"
    );

    let batches = collect(physical, session.task_ctx()).await?;
    let ids: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(ids, vec![1150, 1160]);
    for loc in &p0_p2_files {
        assert_eq!(
            store.read_count(loc.as_ref()),
            0,
            "Tier 1 pruning must perform ZERO object store reads on skipped Delta file {loc}"
        );
    }

    // 2. `input_file_name()` exclusion: regular Join dynamic filter pushes while `input_file_name()`
    //    is excluded from `DeltaScanByAddsExec::pushdown_filter`!
    let input_file_sql = "
        SELECT f.id, f.fn
        FROM (
            SELECT id, input_file_name() AS fn
            FROM delta_fact_lazy
            WHERE length(input_file_name()) > 0
        ) f
        JOIN delta_dim d ON f.id = d.did
        ORDER BY f.id
    ";
    let input_file_plan = build_physical_for_sql(&session, input_file_sql).await?;
    input_file_plan.apply(|node| {
        if let Some(scan) = node.downcast_ref::<DeltaScanByAddsExec>()
            && let Some(pf) = scan.pushdown_filter()
        {
            assert!(
                !sail_common_datafusion::input_file::expression_references_input_file_metadata(pf),
                "DeltaScanByAddsExec::pushdown_filter must exclude input_file_name()"
            );
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let fn_batches = collect(input_file_plan, session.task_ctx()).await?;
    assert_eq!(
        fn_batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
        2
    );

    // 3. Tier 2 Deletion Vector + completed HashJoin dynamic filter -> uses `ParquetRowSelection`
    //    AND prunes RowGroups by statistics AND keeps deleted rows excluded!
    {
        let dv_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let dv_batch = RecordBatch::try_new(
            Arc::clone(&dv_schema),
            vec![Arc::new(Int64Array::from_iter_values(1000..1200))],
        )?;
        let pq_bytes = write_parquet_bytes(&dv_schema, &[dv_batch], 50)?;
        let pq_size = pq_bytes.len() as u64;
        store
            .inner()
            .put(&ObjectPath::from("dv_tbl/data.parquet"), pq_bytes.into())
            .await?;

        // Delete physical row 155 (which corresponds to id = 1155)
        let bitmap = DeletionVectorBitmap::from_row_indices([155u64]);
        let dv_table_url = Url::parse("memory:///dv_tbl/")?;
        let descriptor = write_deletion_vector(
            Arc::clone(store.inner()) as Arc<dyn ObjectStore>,
            &dv_table_url,
            &bitmap,
        )
        .await?;
        let add_json = serde_json::json!({
            "add": {
                "path": "data.parquet",
                "partitionValues": {},
                "size": pq_size,
                "modificationTime": 0,
                "dataChange": true,
                "stats": "{\"numRecords\":200,\"minValues\":{\"id\":1000},\"maxValues\":{\"id\":1199},\"nullCount\":{\"id\":0}}",
                "deletionVector": descriptor,
            }
        });
        let commit0 = format!(
            "{{\"protocol\":{{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"deletionVectors\"],\"writerFeatures\":[\"deletionVectors\"]}}}}\n\
             {{\"metaData\":{{\"id\":\"dv-test-id\",\"format\":{{\"provider\":\"parquet\",\"options\":{{}}}},\"schemaString\":\"{{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[{{\\\"name\\\":\\\"id\\\",\\\"type\\\":\\\"long\\\",\\\"nullable\\\":false,\\\"metadata\\\":{{}}}}]}}\",\"partitionColumns\":[],\"configuration\":{{\"delta.enableDeletionVectors\":\"true\"}}}}}}\n\
             {add_json}\n"
        );
        store
            .inner()
            .put(
                &ObjectPath::from("dv_tbl/_delta_log/00000000000000000000.json"),
                commit0.into(),
            )
            .await?;
        exec_sql(
            &session,
            "CREATE TABLE dv_dim (did BIGINT) USING parquet LOCATION 'memory:///dv_dim/'",
        )
        .await?;
        exec_sql(&session, "INSERT INTO dv_dim VALUES (1150), (1155), (1160)").await?;
        exec_sql(
            &session,
            "CREATE TABLE dv_tbl_lazy USING delta OPTIONS ('metadataAsDataRead' = 'true') LOCATION 'memory:///dv_tbl/'",
        )
        .await?;

        let dv_sql = "
            SELECT f.id
            FROM dv_tbl_lazy f
            JOIN dv_dim d ON f.id = d.did
            ORDER BY f.id
        ";
        let dv_plan = build_physical_for_sql(&session, dv_sql).await?;
        let dv_out = collect(Arc::clone(&dv_plan), session.task_ctx()).await?;
        let dv_ids: Vec<i64> = dv_out
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        // Row 155 (id=1155) is deleted by DV; 1150 and 1160 survive!
        assert_eq!(dv_ids, vec![1150, 1160]);
        assert!(
            sum_metric_across_plan(&dv_plan, "dv_row_selections") >= 1,
            "Completed HashJoin dynamic filter on DV file must use ParquetRowSelection"
        );
        assert!(
            sum_metric_across_plan(&dv_plan, "row_groups_pruned_statistics") >= 3,
            "DV file with ParquetRowSelection must prune non-matching RowGroups via statistics"
        );
    }

    Ok(())
}

#[tokio::test]
async fn test_iceberg_scan_by_data_files_and_delete_apply_two_tier_pruning_in_local_mode()
-> TestResult {
    use datafusion::physical_optimizer::PhysicalOptimizerRule;

    let (session, store) = create_lakehouse_session(false, true)?;
    let ice_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields([
            Arc::new(NestedField::required(
                1,
                "id",
                IcebergType::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::required(
                2,
                "status",
                IcebergType::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::required(
                3,
                "denom",
                IcebergType::Primitive(PrimitiveType::Long),
            )),
        ])
        .build()?;

    let arrow_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "1".to_string(),
        )])),
        Field::new("status", DataType::Utf8, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "2".to_string(),
        )])),
        Field::new("denom", DataType::Int64, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "3".to_string(),
        )])),
    ]));

    let write_data_file = |rel_path: &str,
                           ids: Vec<i64>,
                           statuses: Vec<&str>,
                           denoms: Vec<i64>|
     -> TestResult<(DataFile, u64)> {
        let min_id = *ids.iter().min().unwrap();
        let max_id = *ids.iter().max().unwrap();
        let count = ids.len() as u64;
        let batch = RecordBatch::try_new(
            Arc::clone(&arrow_schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(statuses)),
                Arc::new(Int64Array::from(denoms)),
            ],
        )?;
        let bytes = write_parquet_bytes(&arrow_schema, &[batch], 50)?;
        let size = bytes.len() as u64;
        futures::executor::block_on(store.inner().put(
            &ObjectPath::from(format!("ice_tbl/{rel_path}")),
            bytes.into(),
        ))?;
        let mut df: DataFile = serde_json::from_value(serde_json::json!({
            "content": "DATA",
            "file_path": rel_path,
            "file_format": "PARQUET",
            "partition": [],
            "record_count": count,
            "file_size_in_bytes": size,
            "partition_spec_id": 0
        }))?;
        df.lower_bounds = HashMap::from([(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(min_id)),
        )]);
        df.upper_bounds = HashMap::from([(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(max_id)),
        )]);
        df.null_value_counts = HashMap::from([(1, 0), (2, 0), (3, 0)]);
        Ok((df, size))
    };

    let (df0, _) = write_data_file(
        "data/f0.parquet",
        (0..100).collect(),
        vec!["ok"; 100],
        vec![1; 100],
    )?;
    let mut f1_statuses = vec!["live"; 200];
    let mut f1_denoms = vec![2i64; 200];
    // Physical row 156 (id = 1156) is an old version with status='old' and denom=0 (would div-by-zero if evaluated!)
    f1_statuses[156] = "old";
    f1_denoms[156] = 0;
    let (df1, df1_size) = write_data_file(
        "data/f1.parquet",
        (1000..1200).collect(),
        f1_statuses,
        f1_denoms,
    )?;
    let (df2, _) = write_data_file(
        "data/f2.parquet",
        (2000..2100).collect(),
        vec!["ok"; 100],
        vec![1; 100],
    )?;

    let table_url_str = "memory:///ice_tbl/";
    let table_url = Url::parse(table_url_str)?;
    let store_ctx = StoreContext::new(Arc::clone(&store) as Arc<dyn ObjectStore>, &table_url)?;
    let unpart_spec = PartitionSpec::unpartitioned_spec();
    let mut mwriter = ManifestWriterBuilder::new(
        Some(1),
        None,
        ManifestMetadata::new(
            Arc::new(ice_schema.clone()),
            0,
            unpart_spec.clone(),
            FormatVersion::V2,
            ManifestContentType::Data,
        ),
    )
    .build();
    mwriter.add(df0.clone());
    mwriter.add(df1.clone());
    mwriter.add(df2.clone());
    let mbytes = mwriter.to_avro_bytes_v2()?;
    store_ctx
        .prefixed
        .put(&ObjectPath::from("metadata/m1.avro"), mbytes.into())
        .await?;
    let mut ml_writer = ManifestListWriter::new();
    ml_writer.append(mwriter.into_manifest_file("metadata/m1.avro".into(), 1, 1)?);
    let ml_bytes = ml_writer.to_bytes_with_context(ManifestListWriteContext {
        version: FormatVersion::V2,
        snapshot_id: 1,
        parent_snapshot_id: None,
        sequence_number: 1,
        first_row_id: None,
    })?;
    store_ctx
        .prefixed
        .put(&ObjectPath::from("metadata/snap-1.avro"), ml_bytes.into())
        .await?;
    let snapshot = SnapshotBuilder::new()
        .with_snapshot_id(1)
        .with_sequence_number(1)
        .with_manifest_list("metadata/snap-1.avro")
        .with_summary(Summary::new(Operation::Append))
        .build()?;

    // DELETE f0.parquet and f2.parquet from InMemory to prove Tier 1 skips them with ZERO Parquet I/O!
    store
        .inner()
        .delete(&ObjectPath::from("ice_tbl/data/f0.parquet"))
        .await?;
    store
        .inner()
        .delete(&ObjectPath::from("ice_tbl/data/f2.parquet"))
        .await?;
    store.clear_reads();

    // Part A1: `IcebergManifestScanExec -> IcebergDiscoveryExec -> RepartitionExec -> IcebergScanByDataFilesExec`
    {
        let manifest_scan: Arc<dyn ExecutionPlan> = Arc::new(IcebergManifestScanExec::new(
            table_url_str.to_string(),
            snapshot,
            ManifestPruning::unfiltered(vec![unpart_spec.clone()], Some(ice_schema.clone())),
        ));
        let discovery: Arc<dyn ExecutionPlan> = Arc::new(IcebergDiscoveryExec::new(
            manifest_scan,
            table_url_str.to_string(),
            1,
            false,
        )?);
        let repart: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            discovery,
            Partitioning::RoundRobinBatch(2),
        )?);
        let scan_by_files: Arc<dyn ExecutionPlan> = Arc::new(IcebergScanByDataFilesExec::new(
            repart,
            table_url_str.to_string(),
            Arc::clone(&arrow_schema),
            Some(vec![0, 1]),
            None,
            None,
        )?);

        let dim_schema = Arc::new(Schema::new(vec![Field::new("did", DataType::Int64, false)]));
        let dim_batch = RecordBatch::try_new(
            Arc::clone(&dim_schema),
            vec![Arc::new(Int64Array::from(vec![1150, 1160]))],
        )?;
        let build: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![dim_batch]], dim_schema, None)?;
        let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            build,
            scan_by_files,
            vec![(
                Arc::new(Column::new("did", 0)),
                Arc::new(Column::new("id", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?);

        let optimized = PostFilterPushdown.optimize(join, session.state().config_options())?;
        let batches = collect(optimized, session.task_ctx()).await?;
        let mut got: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                b.column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        got.sort();
        assert_eq!(got, vec![1150, 1160]);
        assert_eq!(
            store.read_count("f0.parquet"),
            0,
            "f0.parquet must have ZERO reads"
        );
        assert_eq!(
            store.read_count("f2.parquet"),
            0,
            "f2.parquet must have ZERO reads"
        );
        assert!(store.read_count("f1.parquet") > 0);
    }

    // Part A2: `IcebergFileTasksExec -> IcebergScanByDataFilesExec` with identity partition defaults + bounds!
    {
        store.clear_reads();
        let part_default_0 = sail_common_datafusion::schema_evolution::encode_field_default(
            &datafusion_common::ScalarValue::Int64(Some(0)),
        )?;
        let part_defaults_0: IdentityPartitionDefaults =
            serde_json::from_value(serde_json::json!({ "1": part_default_0 }))?;
        let task_skipped = IcebergFileTask {
            path: "data/f0.parquet".to_string(), // deleted from store!
            size: 1000,
            records: 100,
            spec_id: 0,
            identity_partition_defaults: part_defaults_0,
            rewrite_scan_context: None,
            prune_meta: Some(DataFilePruneMeta::from_data_file(
                &df0,
                &[],
                Some(&ice_schema),
            )),
        };
        let mut task_kept = IcebergFileTask::from(&df1);
        task_kept.prune_meta = Some(DataFilePruneMeta::from_data_file(
            &df1,
            &[],
            Some(&ice_schema),
        ));
        let tasks_exec: Arc<dyn ExecutionPlan> = Arc::new(IcebergFileTasksExec::try_new(vec![
            vec![task_skipped, task_kept],
        ])?);
        let scan_by_tasks: Arc<dyn ExecutionPlan> = Arc::new(IcebergScanByDataFilesExec::new(
            tasks_exec,
            table_url_str.to_string(),
            Arc::clone(&arrow_schema),
            Some(vec![0]),
            None,
            None,
        )?);
        let dim_schema = Arc::new(Schema::new(vec![Field::new("did", DataType::Int64, false)]));
        let dim_batch = RecordBatch::try_new(
            Arc::clone(&dim_schema),
            vec![Arc::new(Int64Array::from(vec![1150]))],
        )?;
        let build: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![dim_batch]], dim_schema, None)?;
        let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            build,
            scan_by_tasks,
            vec![(
                Arc::new(Column::new("did", 0)),
                Arc::new(Column::new("id", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let optimized = PostFilterPushdown.optimize(join, session.state().config_options())?;
        let batches = collect(optimized, session.task_ctx()).await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(store.read_count("f0.parquet"), 0);
    }

    // Part B: `IcebergDeleteApplyExec` MoR Two-Tier Pruning + Position Delete + Equality Delete semantics!
    {
        // Position Delete file for f1.parquet deleting physical row 155 (id = 1155)
        let pos_del_schema = Arc::new(Schema::new(vec![
            Field::new("file_path", DataType::Utf8, false),
            Field::new("pos", DataType::Int64, false),
        ]));
        let pos_del_batch = RecordBatch::try_new(
            Arc::clone(&pos_del_schema),
            vec![
                Arc::new(StringArray::from(vec!["data/f1.parquet"])),
                Arc::new(Int64Array::from(vec![155i64])),
            ],
        )?;
        let pos_del_bytes = write_parquet_bytes(&pos_del_schema, &[pos_del_batch], 50)?;
        let pos_del_size = pos_del_bytes.len() as u64;
        store
            .inner()
            .put(
                &ObjectPath::from("ice_tbl/data/pos_del_1.parquet"),
                pos_del_bytes.into(),
            )
            .await?;

        // Equality Delete file for f1.parquet deleting id = 1156 (which had status='old', denom=0)
        let eq_del_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "1".to_string(),
            )])),
        ]));
        let eq_del_batch = RecordBatch::try_new(
            Arc::clone(&eq_del_schema),
            vec![Arc::new(Int64Array::from(vec![1156i64]))],
        )?;
        let eq_del_bytes = write_parquet_bytes(&eq_del_schema, &[eq_del_batch], 50)?;
        let eq_del_size = eq_del_bytes.len() as u64;
        store
            .inner()
            .put(
                &ObjectPath::from("ice_tbl/data/eq_del_1.parquet"),
                eq_del_bytes.into(),
            )
            .await?;

        // Newer clean file containing the updated row (id=1156, status='updated', denom=5)
        let (_df_new, df_new_size) =
            write_data_file("data/f_new.parquet", vec![1156], vec!["updated"], vec![5])?;

        let make_dirty_branch = |rel_path: &str,
                                 size: u64,
                                 exact_rows: Option<usize>,
                                 pos_del_path: &str,
                                 pos_size: u64,
                                 eq_del_path: &str,
                                 eq_size: u64,
                                 meta: DataFilePruneMeta|
         -> TestResult<Arc<dyn ExecutionPlan>> {
            let mut pf = PartitionedFile::new(format!("ice_tbl/{rel_path}"), size);
            if let Some(r) = exact_rows {
                let mut st = Statistics::new_unknown(&arrow_schema);
                st.num_rows = Precision::Exact(r);
                pf.statistics = Some(Arc::new(st));
            }
            let cfg = FileScanConfigBuilder::new(
                ObjectStoreUrl::parse("memory:///")?,
                Arc::new(ParquetSource::new(Arc::clone(&arrow_schema))),
            )
            .with_file_groups(vec![FileGroup::from(vec![pf])])
            .with_output_partitioning(Some(Partitioning::UnknownPartitioning(1)))
            .with_preserve_order(true)
            .build();
            let scan = DataSourceExec::from_data_source(cfg);
            Ok(Arc::new(
                IcebergDeleteApplyExec::new(
                    scan,
                    rel_path.to_string(),
                    vec![PositionDeleteFile::File {
                        path: pos_del_path.to_string(),
                        size: pos_size,
                        file_format: DataFileFormat::Parquet,
                    }],
                    vec![EqualityDeleteFile {
                        path: eq_del_path.to_string(),
                        size: eq_size,
                        file_format: DataFileFormat::Parquet,
                        equality_ids: vec![1],
                    }],
                    table_url_str.to_string(),
                    ice_schema.clone(),
                )
                .with_prune_meta(Some(meta)),
            ))
        };

        // Test BOTH `exact_rows = Some(200)` (`ParquetRowSelection` path) AND `exact_rows = None`
        // (fallback `RowNumber` virtual column path so RowGroup 0 pruning NEVER shifts row_offset!)
        for exact_rows in [Some(200usize), None] {
            store.clear_reads();
            let clean_cfg = FileScanConfigBuilder::new(
                ObjectStoreUrl::parse("memory:///")?,
                Arc::new(ParquetSource::new(Arc::clone(&arrow_schema))),
            )
            .with_file_groups(vec![FileGroup::from(vec![PartitionedFile::new(
                "ice_tbl/data/f_new.parquet",
                df_new_size,
            )])])
            .build();
            let clean_branch: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(clean_cfg);
            let dirty0 = make_dirty_branch(
                "data/f0.parquet",
                1000,
                Some(100),
                "data/missing_pos_del_0.parquet",
                100,
                "data/missing_eq_del_0.parquet",
                100,
                DataFilePruneMeta::from_data_file(&df0, &[], Some(&ice_schema)),
            )?;
            let dirty1 = make_dirty_branch(
                "data/f1.parquet",
                df1_size,
                exact_rows,
                "data/pos_del_1.parquet",
                pos_del_size,
                "data/eq_del_1.parquet",
                eq_del_size,
                DataFilePruneMeta::from_data_file(&df1, &[], Some(&ice_schema)),
            )?;
            let unioned: Arc<dyn ExecutionPlan> =
                UnionExec::try_new(vec![Arc::clone(&clean_branch), dirty0, dirty1])?;

            // Fallible filter `(100 / denom) > 5` above the scan verifies equality-deleted row
            // `(id=1156, denom=0)` NEVER triggers divide-by-zero!
            let fallible_pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                Arc::new(BinaryExpr::new(
                    lit(100i64),
                    Operator::Divide,
                    Arc::new(Column::new("denom", 2)),
                )),
                Operator::Gt,
                lit(5i64),
            ));
            let filtered: Arc<dyn ExecutionPlan> =
                Arc::new(FilterExec::try_new(fallible_pred, unioned)?);

            let dim_schema = Arc::new(Schema::new(vec![Field::new("did", DataType::Int64, false)]));
            let dim_batch = RecordBatch::try_new(
                Arc::clone(&dim_schema),
                vec![Arc::new(Int64Array::from(vec![1150, 1155, 1156, 1160]))],
            )?;
            let build: Arc<dyn ExecutionPlan> =
                MemorySourceConfig::try_new_exec(&[vec![dim_batch]], dim_schema, None)?;
            let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
                build,
                filtered,
                vec![(
                    Arc::new(Column::new("did", 0)),
                    Arc::new(Column::new("id", 0)),
                )],
                None,
                &JoinType::Inner,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )?);

            let cfg_opts_arc = Arc::clone(session.state().config_options());
            let cfg_opts = cfg_opts_arc.as_ref();
            let plan = PreFilterPushdown.optimize(join, cfg_opts)?;
            let plan = PostFilterPushdown.optimize(plan, cfg_opts)?;

            let batches = collect(Arc::clone(&plan), session.task_ctx()).await?;
            let mut rows: Vec<(i64, String)> = Vec::new();
            for b in &batches {
                let ids = b
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let sts = b
                    .column_by_name("status")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                for i in 0..b.num_rows() {
                    rows.push((ids.value(i), sts.value(i).to_string()));
                }
            }
            rows.sort();
            assert_eq!(
                rows,
                vec![
                    (1150, "live".to_string()),
                    (1156, "updated".to_string()),
                    (1160, "live".to_string()),
                ],
                "MoR exactness failed for exact_rows={exact_rows:?}"
            );
            assert_eq!(
                store.read_count("f0.parquet"),
                0,
                "Tier 1 must skip dirty0 data file"
            );
            assert_eq!(
                store.read_count("missing_pos_del_0"),
                0,
                "Tier 1 must skip dirty0 position delete file"
            );
            assert_eq!(
                store.read_count("missing_eq_del_0"),
                0,
                "Tier 1 must skip dirty0 equality delete file"
            );
            let rg_pruned = sum_metric_across_plan(&plan, "parquet_row_groups_pruned")
                + sum_metric_across_plan(&plan, "row_groups_pruned_statistics");
            assert!(
                rg_pruned >= 3,
                "Tier 2 must prune first 3 RowGroups [1000..1150] on dirty1 (exact_rows={exact_rows:?}, rg_pruned={rg_pruned})"
            );
        }
    }

    Ok(())
}

#[test]
fn test_iceberg_v2_mor_streaming_metadata_as_data_read_in_local_mode() -> Result<(), String> {
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?
                .block_on(iceberg_v2_mor_streaming_metadata_as_data_read_inner())
                .map_err(|e| e.to_string())
        })
        .map_err(|e| e.to_string())?
        .join()
        .unwrap_or_else(|e| std::panic::resume_unwind(e))
}

async fn iceberg_v2_mor_streaming_metadata_as_data_read_inner() -> TestResult {
    use sail_iceberg::spec::manifest::DataContentType;

    let (session, store) = create_lakehouse_session(false, true)?;
    let ice_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields([
            Arc::new(NestedField::required(
                1,
                "id",
                IcebergType::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::required(
                2,
                "status",
                IcebergType::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::required(
                3,
                "denom",
                IcebergType::Primitive(PrimitiveType::Long),
            )),
        ])
        .build()?;
    let arrow_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "1".to_string(),
        )])),
        Field::new("status", DataType::Utf8, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "2".to_string(),
        )])),
        Field::new("denom", DataType::Int64, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "3".to_string(),
        )])),
    ]));

    let table_url_str = "memory:///ice_mor_stream/";
    let table_url = Url::parse(table_url_str)?;
    let store_ctx = StoreContext::new(Arc::clone(&store) as Arc<dyn ObjectStore>, &table_url)?;
    let unpart_spec = PartitionSpec::unpartitioned_spec();

    let write_df = |rel_path: &str,
                    ids: Vec<i64>,
                    statuses: Vec<&str>,
                    denoms: Vec<i64>|
     -> TestResult<DataFile> {
        let min_id = *ids.iter().min().unwrap();
        let max_id = *ids.iter().max().unwrap();
        let count = ids.len() as u64;
        let batch = RecordBatch::try_new(
            Arc::clone(&arrow_schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(statuses)),
                Arc::new(Int64Array::from(denoms)),
            ],
        )?;
        let bytes = write_parquet_bytes(&arrow_schema, &[batch], 50)?;
        let size = bytes.len() as u64;
        futures::executor::block_on(
            store_ctx
                .prefixed
                .put(&ObjectPath::from(rel_path), bytes.into()),
        )?;
        let mut df: DataFile = serde_json::from_value(serde_json::json!({
            "content": "DATA",
            "file_path": rel_path,
            "file_format": "PARQUET",
            "partition": [],
            "record_count": count,
            "file_size_in_bytes": size,
            "partition_spec_id": 0
        }))?;
        df.lower_bounds = HashMap::from([(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(min_id)),
        )]);
        df.upper_bounds = HashMap::from([(
            1,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(max_id)),
        )]);
        df.null_value_counts = HashMap::from([(1, 0), (2, 0), (3, 0)]);
        Ok(df)
    };

    // Data manifest seq=1: f0 [0..100), f1 [1000..1200) (row 156 has denom=0), f2 [2000..2100)
    let df0 = write_df(
        "data/f0.parquet",
        (0..100).collect(),
        vec!["ok"; 100],
        vec![2; 100],
    )?;
    let mut f1_statuses = vec!["live"; 200];
    let mut f1_denoms = vec![2i64; 200];
    f1_statuses[156] = "old";
    f1_denoms[156] = 0; // Equality-deleted row would divide-by-zero if evaluated!
    let df1 = write_df(
        "data/f1.parquet",
        (1000..1200).collect(),
        f1_statuses,
        f1_denoms,
    )?;
    let df2 = write_df(
        "data/f2.parquet",
        (2000..2100).collect(),
        vec!["ok"; 100],
        vec![2; 100],
    )?;

    let mut data_m1 = ManifestWriterBuilder::new(
        Some(1),
        None,
        ManifestMetadata::new(
            Arc::new(ice_schema.clone()),
            0,
            unpart_spec.clone(),
            FormatVersion::V2,
            ManifestContentType::Data,
        ),
    )
    .build();
    data_m1.add(df0);
    data_m1.add(df1);
    data_m1.add(df2);
    store_ctx
        .prefixed
        .put(
            &ObjectPath::from("metadata/m-data-1.avro"),
            data_m1.to_avro_bytes_v2()?.into(),
        )
        .await?;

    // Delete manifest seq=2: pos_del_0 (for f0), pos_del_1 (row 155 -> id=1155 in f1), eq_del_1 (id=1156)
    let pos_del_schema = Arc::new(Schema::new(vec![
        Field::new("file_path", DataType::Utf8, false),
        Field::new("pos", DataType::Int64, false),
    ]));
    let pos0_bytes = write_parquet_bytes(
        &pos_del_schema,
        &[RecordBatch::try_new(
            Arc::clone(&pos_del_schema),
            vec![
                Arc::new(StringArray::from(vec!["data/f0.parquet"])),
                Arc::new(Int64Array::from(vec![5i64])),
            ],
        )?],
        50,
    )?;
    let pos0_size = pos0_bytes.len() as u64;
    store_ctx
        .prefixed
        .put(
            &ObjectPath::from("data/pos_del_0.parquet"),
            pos0_bytes.into(),
        )
        .await?;

    let pos1_bytes = write_parquet_bytes(
        &pos_del_schema,
        &[RecordBatch::try_new(
            Arc::clone(&pos_del_schema),
            vec![
                Arc::new(StringArray::from(vec!["data/f1.parquet"])),
                Arc::new(Int64Array::from(vec![155i64])),
            ],
        )?],
        50,
    )?;
    let pos1_size = pos1_bytes.len() as u64;
    store_ctx
        .prefixed
        .put(
            &ObjectPath::from("data/pos_del_1.parquet"),
            pos1_bytes.into(),
        )
        .await?;

    let eq_del_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "1".to_string(),
        )])),
    ]));
    let eq1_bytes = write_parquet_bytes(
        &eq_del_schema,
        &[RecordBatch::try_new(
            Arc::clone(&eq_del_schema),
            vec![Arc::new(Int64Array::from(vec![1156i64]))],
        )?],
        50,
    )?;
    let eq1_size = eq1_bytes.len() as u64;
    store_ctx
        .prefixed
        .put(&ObjectPath::from("data/eq_del_1.parquet"), eq1_bytes.into())
        .await?;

    let mut del_m2 = ManifestWriterBuilder::new(
        Some(2),
        None,
        ManifestMetadata::new(
            Arc::new(ice_schema.clone()),
            0,
            unpart_spec.clone(),
            FormatVersion::V2,
            ManifestContentType::Deletes,
        ),
    )
    .build();
    let mut pos_df0: DataFile = serde_json::from_value(serde_json::json!({
        "content": "POSITIONDELETES",
        "file_path": "data/pos_del_0.parquet",
        "file_format": "PARQUET",
        "partition": [],
        "record_count": 1,
        "file_size_in_bytes": pos0_size,
        "partition_spec_id": 0
    }))?;
    pos_df0.content = DataContentType::PositionDeletes;
    pos_df0.referenced_data_file = Some("data/f0.parquet".to_string());
    del_m2.add(pos_df0);

    let mut pos_df1: DataFile = serde_json::from_value(serde_json::json!({
        "content": "POSITIONDELETES",
        "file_path": "data/pos_del_1.parquet",
        "file_format": "PARQUET",
        "partition": [],
        "record_count": 1,
        "file_size_in_bytes": pos1_size,
        "partition_spec_id": 0
    }))?;
    pos_df1.content = DataContentType::PositionDeletes;
    pos_df1.referenced_data_file = Some("data/f1.parquet".to_string());
    del_m2.add(pos_df1);

    let mut eq_df1: DataFile = serde_json::from_value(serde_json::json!({
        "content": "EQUALITYDELETES",
        "file_path": "data/eq_del_1.parquet",
        "file_format": "PARQUET",
        "partition": [],
        "record_count": 1,
        "file_size_in_bytes": eq1_size,
        "partition_spec_id": 0
    }))?;
    eq_df1.content = DataContentType::EqualityDeletes;
    eq_df1.equality_ids = vec![1];
    del_m2.add(eq_df1);

    store_ctx
        .prefixed
        .put(
            &ObjectPath::from("metadata/m-del-2.avro"),
            del_m2.to_avro_bytes_v2()?.into(),
        )
        .await?;

    // Clean data manifest seq=3: f_new.parquet inserting updated row (id=1156, status='updated', denom=5)
    // Because seq=3 > eq_del seq=2, f_new has NO applicable deletes (tests mixed clean + dirty streaming!)
    let df_new = write_df("data/f_new.parquet", vec![1156], vec!["updated"], vec![5])?;
    let mut data_m3 = ManifestWriterBuilder::new(
        Some(3),
        None,
        ManifestMetadata::new(
            Arc::new(ice_schema),
            0,
            unpart_spec,
            FormatVersion::V2,
            ManifestContentType::Data,
        ),
    )
    .build();
    data_m3.add(df_new);
    store_ctx
        .prefixed
        .put(
            &ObjectPath::from("metadata/m-data-3.avro"),
            data_m3.to_avro_bytes_v2()?.into(),
        )
        .await?;

    let mut ml = ManifestListWriter::new();
    ml.append(data_m1.into_manifest_file("metadata/m-data-1.avro".into(), 1, 1)?);
    ml.append(del_m2.into_manifest_file("metadata/m-del-2.avro".into(), 2, 2)?);
    ml.append(data_m3.into_manifest_file("metadata/m-data-3.avro".into(), 3, 3)?);
    let ml_bytes = ml.to_bytes_with_context(ManifestListWriteContext {
        version: FormatVersion::V2,
        snapshot_id: 3,
        parent_snapshot_id: None,
        sequence_number: 3,
        first_row_id: None,
    })?;
    store_ctx
        .prefixed
        .put(&ObjectPath::from("metadata/snap-3.avro"), ml_bytes.into())
        .await?;

    let meta_json = serde_json::json!({
        "format-version": 2,
        "table-uuid": "33333333-3333-3333-3333-333333333333",
        "location": "memory:///ice_mor_stream",
        "last-sequence-number": 3,
        "last-updated-ms": 3_000,
        "last-column-id": 3,
        "current-schema-id": 0,
        "schemas": [{
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"},
                {"id": 2, "name": "status", "required": true, "type": "string"},
                {"id": 3, "name": "denom", "required": true, "type": "long"}
            ]
        }],
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "default-spec-id": 0,
        "last-partition-id": 999,
        "properties": {},
        "current-snapshot-id": 3,
        "snapshots": [{
            "snapshot-id": 3,
            "sequence-number": 3,
            "timestamp-ms": 3_000,
            "manifest-list": "memory:///ice_mor_stream/metadata/snap-3.avro",
            "summary": {"operation": "overwrite"},
            "schema-id": 0
        }],
        "snapshot-log": [{"timestamp-ms": 3_000, "snapshot-id": 3}],
        "metadata-log": [],
        "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0,
        "refs": {"main": {"snapshot-id": 3, "type": "branch"}}
    });
    store_ctx
        .prefixed
        .put(
            &ObjectPath::from("metadata/v1.metadata.json"),
            serde_json::to_vec(&meta_json)?.into(),
        )
        .await?;
    store_ctx
        .prefixed
        .put(&ObjectPath::from("metadata/version-hint.text"), "1".into())
        .await?;

    // Delete f0, pos_del_0, and f2 from object store so any read on them would fail!
    for rel in [
        "data/f0.parquet",
        "data/pos_del_0.parquet",
        "data/f2.parquet",
    ] {
        store_ctx.prefixed.delete(&ObjectPath::from(rel)).await?;
    }

    exec_sql(
        &session,
        "CREATE TABLE ice_mor_lazy USING iceberg OPTIONS ('metadataAsDataRead' = 'true') LOCATION 'memory:///ice_mor_stream/'",
    )
    .await?;
    exec_sql(
        &session,
        "CREATE TABLE mor_stream_dim (did BIGINT) USING parquet LOCATION 'memory:///mor_stream_dim/'",
    )
    .await?;
    exec_sql(
        &session,
        "INSERT INTO mor_stream_dim VALUES (1150), (1155), (1156), (1160)",
    )
    .await?;

    // 1. Planning performs ZERO manifest/delete-manifest reads AND emits streaming
    //    `IcebergManifestScanExec -> IcebergScanByDataFilesExec` (no UnionExec fallback)!
    store.clear_reads();
    let join_sql = "
        SELECT m.id, m.status
        FROM ice_mor_lazy m
        JOIN mor_stream_dim d ON m.id = d.did
        WHERE (100 / m.denom) > 5
        ORDER BY m.id
    ";
    let physical = build_physical_for_sql(&session, join_sql).await?;
    assert_eq!(
        store.read_count(".avro"),
        0,
        "Planning metadataAsDataRead=true MoR table must perform ZERO Avro manifest reads"
    );

    let mut saw_manifest_scan = false;
    let mut saw_scan_by_files = false;
    let mut saw_union = false;
    physical.apply(|node| {
        if node.is::<IcebergManifestScanExec>() {
            saw_manifest_scan = true;
        }
        if node.is::<IcebergScanByDataFilesExec>() {
            saw_scan_by_files = true;
        }
        if node.is::<UnionExec>() {
            saw_union = true;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert!(saw_manifest_scan, "expected IcebergManifestScanExec");
    assert!(saw_scan_by_files, "expected IcebergScanByDataFilesExec");
    assert!(
        !saw_union,
        "MoR table with metadataAsDataRead=true must stream via IcebergScanByDataFilesExec without UnionExec"
    );

    // 2. Execute end-to-end: exact Position + Equality delete semantics, fallible filter safety,
    //    and ZERO object-store reads on skipped data + delete files!
    let batches = collect(physical, session.task_ctx()).await?;
    let mut rows = Vec::new();
    for b in &batches {
        let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let sts = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        for i in 0..b.num_rows() {
            rows.push((ids.value(i), sts.value(i).to_string()));
        }
    }
    assert_eq!(
        rows,
        vec![
            (1150, "live".to_string()),
            (1156, "updated".to_string()),
            (1160, "live".to_string()),
        ]
    );
    assert_eq!(store.read_count("f0.parquet"), 0);
    assert_eq!(store.read_count("pos_del_0.parquet"), 0);
    assert_eq!(store.read_count("f2.parquet"), 0);

    // 3. `input_file_name()` + `count(*)` on streaming MoR path!
    let fn_rows = exec_sql(
        &session,
        "SELECT id, length(input_file_name()) > 0 FROM ice_mor_lazy WHERE id IN (1150, 1155, 1156) ORDER BY id",
    )
    .await?;
    let total_fn_rows: usize = fn_rows.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(
        total_fn_rows, 2,
        "1155 is pos-deleted, 1150 and updated 1156 survive"
    );

    let cnt_batches = exec_sql(
        &session,
        "SELECT count(*) FROM ice_mor_lazy WHERE id BETWEEN 1150 AND 1160",
    )
    .await?;
    let cnt = cnt_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    // 11 rows in [1150..=1160] in f1, minus pos-deleted 1155, minus eq-deleted old 1156, plus updated 1156 in f_new = 10!
    assert_eq!(cnt, 10);

    // 4. Lazy Delete Manifest loading: when all data files are pruned by static/dynamic bounds,
    //    `m-del-2.avro` is NEVER even read from the object store!
    store.clear_reads();
    let empty_batches = exec_sql(&session, "SELECT id FROM ice_mor_lazy WHERE id = 999999").await?;
    assert_eq!(
        empty_batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        0
    );
    assert_eq!(
        store.read_count("m-del-2.avro"),
        0,
        "Delete manifest must NOT be read when zero data files survive pruning"
    );

    Ok(())
}
