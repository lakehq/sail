// SPDX-License-Identifier: Apache-2.0

use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::NullEquality;
use datafusion::common::stats::Precision::{self, Absent, Exact, Inexact};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::test::exec::StatisticsExec;

use super::*;

fn input(
    name: &str,
    data_type: DataType,
    rows: Precision<usize>,
    bytes: Precision<usize>,
) -> Arc<dyn ExecutionPlan> {
    let schema = Schema::new(vec![Field::new(name, data_type, false)]);
    let mut stats = Statistics::new_unknown(&schema);
    stats.num_rows = rows;
    stats.total_byte_size = bytes;
    Arc::new(StatisticsExec::new(stats, schema))
}

#[test]
fn size_evidence() -> Result<()> {
    let mut config = ConfigOptions::new();
    config.optimizer.hash_join_single_partition_threshold = 80;
    config.optimizer.hash_join_single_partition_threshold_rows = 11;
    let context = ConfigOnlyContext::new(&config);
    use DataType::{Int64, Utf8};
    for (ty, rows, bytes, expected) in [
        (Utf8, Absent, Exact(80), true),
        (Utf8, Exact(1), Exact(81), false),
        (Utf8, Absent, Inexact(79), true),
        (Utf8, Exact(1), Inexact(81), false),
        (Utf8, Exact(1), Absent, false),
        (Utf8, Inexact(1), Absent, false),
        (Int64, Inexact(10), Absent, true),
        // Exact encoded bytes do not override a larger fixed-width row count.
        (Int64, Exact(11), Exact(16), false),
        (Int64, Exact(10), Exact(16), true),
        (Int64, Absent, Exact(80), true),
        (Int64, Exact(11), Absent, false),
        (DataType::Int8, Exact(11), Absent, false),
        (DataType::FixedSizeBinary(128), Exact(1), Absent, false),
        (Int64, Absent, Absent, false),
        (Int64, Exact(0), Exact(0), true),
    ] {
        let plan = input("x", ty.clone(), rows, bytes);
        let stats = get_stats(&plan, &context)?;
        assert_eq!(
            broadcast::can_collect(&plan, &stats, None, &config.optimizer, |p| get_stats(
                p, &context
            )),
            expected,
            "{ty:?} {rows:?} {bytes:?}"
        );
    }
    Ok(())
}

#[test]
fn exact_file_size_is_not_a_decoded_payload_bound() -> Result<()> {
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion_datasource::PartitionedFile;
    use datafusion_datasource::source::DataSourceExec;
    use sail_data_source::formats::parquet::ParquetPayloadSizes;

    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, false)]));
    let mut file = PartitionedFile::new("data.parquet", 1159);
    file.extensions.insert(ParquetPayloadSizes {
        rows: 32,
        bytes: [("v".to_owned(), Box::from([32 * 4096]))]
            .into_iter()
            .collect(),
    });
    let mut stats = Statistics::new_unknown(&schema);
    stats.num_rows = Exact(32);
    stats.total_byte_size = Exact(1159);
    let source = Arc::new(ParquetSource::new(schema));
    let scan = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
        .with_file(file)
        .with_statistics(stats)
        .build();
    let file_stats = scan.statistics();
    let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(scan);
    let wrapped: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(plan.clone()));
    for plan in [plan, wrapped] {
        for (threshold, expected) in [(65536, false), (131584, true)] {
            let mut config = ConfigOptions::new();
            config.optimizer.hash_join_single_partition_threshold = threshold;
            let context = ConfigOnlyContext::new(&config);
            // Pass the raw file statistics directly. An identity projection
            // in DataFusion may already have downgraded the size to Inexact.
            assert_eq!(
                broadcast::can_collect(&plan, &file_stats, None, &config.optimizer, |p| get_stats(
                    p, &context
                )),
                expected,
                "{} at {threshold} bytes",
                plan.name()
            );
        }
    }
    Ok(())
}

fn join(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    mode: PartitionMode,
    null_aware: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    let keys = vec![(
        Arc::new(Column::new(left.schema().field(0).name(), 0)) as _,
        Arc::new(Column::new(right.schema().field(0).name(), 0)) as _,
    )];
    Ok(Arc::new(HashJoinExec::try_new(
        left,
        right,
        keys,
        None,
        if null_aware {
            &JoinType::LeftAnti
        } else {
            &JoinType::Inner
        },
        None,
        mode,
        NullEquality::NullEqualsNothing,
        null_aware,
    )?))
}

fn selected(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> Result<(PartitionMode, String)> {
    let schema = plan.schema();
    let plan = JoinSelection::new().optimize(plan, config)?;
    assert_eq!(plan.schema(), schema);
    // Swapping an inner join adds a projection to restore the output order.
    let plan = plan
        .downcast_ref::<ProjectionExec>()
        .map_or(&plan, ProjectionExec::input);
    let join = plan
        .downcast_ref::<HashJoinExec>()
        .ok_or_else(|| datafusion::common::internal_datafusion_err!("expected hash join"))?;
    Ok((
        *join.partition_mode(),
        join.left().schema().field(0).name().clone(),
    ))
}

#[test]
fn only_swap_to_an_eligible_build_side() -> Result<()> {
    use PartitionMode::{Auto, CollectLeft, Partitioned};
    let mut config = ConfigOptions::new();
    let unsafe_side = input("wide", DataType::Utf8, Inexact(1), Absent);
    // An alias keeps meaningful byte statistics for a variable-width column.
    let small: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        [ProjectionExpr::new(
            Arc::new(Column::new("source", 0)),
            "small",
        )],
        input("source", DataType::Utf8, Exact(20), Exact(200)),
    )?);
    let plan = join(unsafe_side.clone(), small.clone(), Auto, false)?;
    assert_eq!(
        selected(plan.clone(), &config)?,
        (CollectLeft, "small".into())
    );
    config.optimizer.join_reordering = false;
    assert_eq!(selected(plan, &config)?, (Partitioned, "wide".into()));
    assert_eq!(
        selected(join(small, unsafe_side, Auto, false)?, &config)?,
        (CollectLeft, "small".into())
    );
    Ok(())
}

#[test]
fn disabled_threshold_preserves_required_and_explicit_collection() -> Result<()> {
    use PartitionMode::{Auto, CollectLeft, Partitioned};
    let mut config = ConfigOptions::new();
    config.optimizer.hash_join_single_partition_threshold = 0;
    let left = input("l", DataType::Int64, Exact(1), Absent);
    let right = input("r", DataType::Int64, Exact(2), Exact(16));
    for (mode, null_aware, expected) in [
        (Auto, false, Partitioned),
        (CollectLeft, false, CollectLeft),
        (Auto, true, CollectLeft),
    ] {
        let plan = join(left.clone(), right.clone(), mode, null_aware)?;
        assert_eq!(selected(plan, &config)?.0, expected);
    }
    Ok(())
}

#[test]
fn inexact_shared_join_size_requires_small_inputs_or_a_limit() -> Result<()> {
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_plan::Partitioning;
    use datafusion::physical_plan::limit::GlobalLimitExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
    use sail_physical_plan::shared_cte::{SharedCte, SharedCteScanExec};

    let mut config = ConfigOptions::new();
    config.optimizer.hash_join_single_partition_threshold = 160;
    let context = ConfigOnlyContext::new(&config);
    let source = join(
        input("a", DataType::Int64, Exact(1000), Exact(8000)),
        input("b", DataType::Int64, Exact(1), Exact(8)),
        PartitionMode::Partitioned,
        false,
    )?;
    let mut stats = Statistics::new_unknown(&source.schema());
    stats.num_rows = Inexact(2);
    stats.total_byte_size = Inexact(32);
    let cte = SharedCte::new(0, "keys".into(), Partitioning::UnknownPartitioning(2))
        .with_plan(source.clone());
    let scan: Arc<dyn ExecutionPlan> = Arc::new(SharedCteScanExec::new(
        Arc::new(cte),
        source.schema(),
        &stats,
        None,
    ));
    let eligible = |plan: &Arc<dyn ExecutionPlan>| {
        broadcast::can_collect(plan, &stats, None, &config.optimizer, |p| {
            get_stats(p, &context)
        })
    };
    assert!(!eligible(&scan));
    let limited: Arc<dyn ExecutionPlan> =
        Arc::new(GlobalLimitExec::new(Arc::clone(&scan), 0, Some(10)));
    assert!(eligible(&limited));

    // Two local TopKs can return 20 rows. Only the merge bounds the build at 10.
    let key = PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)));
    let order = LexOrdering::new([key])
        .ok_or_else(|| datafusion::common::internal_datafusion_err!("empty ordering"))?;
    let local: Arc<dyn ExecutionPlan> = Arc::new(
        SortExec::new(order.clone(), scan)
            .with_preserve_partitioning(true)
            .with_fetch(Some(10)),
    );
    assert!(!eligible(&local));
    let merge: Arc<dyn ExecutionPlan> =
        Arc::new(SortPreservingMergeExec::new(order, local).with_fetch(Some(10)));
    assert!(eligible(&merge));
    Ok(())
}

#[test]
fn filtered_sort_merge_join_checks_the_size_of_matching_pairs() -> Result<()> {
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::joins::SortMergeJoinExec;

    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("keep", DataType::Boolean, false),
    ]);
    let mut stats = Statistics::new_unknown(&schema);
    stats.num_rows = Exact(128);
    stats.total_byte_size = Exact(128 * 9);
    stats.column_statistics[0].distinct_count = Exact(1);
    let side = || -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(FilterExec::try_new(
            Arc::new(Column::new("keep", 1)),
            Arc::new(StatisticsExec::new(stats.clone(), schema.clone())),
        )?))
    };
    let plan: Arc<dyn ExecutionPlan> = Arc::new(
        SortMergeJoinExec::try_new(
            side()?,
            side()?,
            vec![(Arc::new(Column::new("k", 0)), Arc::new(Column::new("k", 0)))],
            None,
            JoinType::Inner,
            vec![Default::default()],
            NullEquality::NullEqualsNothing,
        )?
        .with_projection(Some(vec![0]))?,
    );
    // Simulate a small downstream estimate. Each side fits, but the repeated
    // key can produce 128 * 128 matches, each with one retained Int64.
    let mut estimated = Statistics::new_unknown(&plan.schema());
    estimated.num_rows = Inexact(1024);
    estimated.total_byte_size = Inexact(8192);
    for (threshold, expected) in [(65536, false), (131072, true)] {
        let mut config = ConfigOptions::new();
        config.optimizer.hash_join_single_partition_threshold = threshold;
        let context = ConfigOnlyContext::new(&config);
        assert_eq!(
            broadcast::can_collect(&plan, &estimated, None, &config.optimizer, |p| {
                get_stats(p, &context)
            }),
            expected,
        );
    }
    Ok(())
}

#[test]
fn semi_and_anti_build_size_uses_the_projected_retained_side() -> Result<()> {
    use datafusion::physical_plan::joins::SortMergeJoinExec;

    let schema = Schema::new(vec![
        Field::new("unused", DataType::Int64, false),
        Field::new("k", DataType::Int32, false),
    ]);
    let mut stats = Statistics::new_unknown(&schema);
    stats.num_rows = Exact(100);
    stats.total_byte_size = Exact(1200);
    let retained: Arc<dyn ExecutionPlan> = Arc::new(StatisticsExec::new(stats, schema));
    let matches = input("m", DataType::Int32, Exact(100_000), Exact(400_000));
    let k = Arc::new(Column::new("k", 1));
    let m = Arc::new(Column::new("m", 0));
    for kind in [
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::RightSemi,
        JoinType::RightAnti,
    ] {
        let (left, right, keys) = if matches!(kind, JoinType::LeftSemi | JoinType::LeftAnti) {
            (retained.clone(), matches.clone(), (k.clone(), m.clone()))
        } else {
            (matches.clone(), retained.clone(), (m.clone(), k.clone()))
        };
        let on = vec![(keys.0 as _, keys.1 as _)];
        let plans: [Arc<dyn ExecutionPlan>; 3] = [
            Arc::new(HashJoinExec::try_new(
                left.clone(),
                right.clone(),
                on.clone(),
                None,
                &kind,
                Some(vec![1]),
                PartitionMode::Partitioned,
                NullEquality::NullEqualsNothing,
                false,
            )?),
            Arc::new(
                SortMergeJoinExec::try_new(
                    left.clone(),
                    right.clone(),
                    on,
                    None,
                    kind,
                    vec![Default::default()],
                    NullEquality::NullEqualsNothing,
                )?
                .with_projection(Some(vec![1]))?,
            ),
            Arc::new(NestedLoopJoinExec::try_new(
                left,
                right,
                None,
                &kind,
                Some(vec![1]),
            )?),
        ];
        for plan in plans {
            // Even if we expect only one row to survive, all 100 keys could pass.
            let mut estimate = Statistics::new_unknown(&plan.schema());
            estimate.num_rows = Inexact(1);
            estimate.total_byte_size = Inexact(4);
            for (threshold, expected) in [(399, false), (400, true)] {
                let mut config = ConfigOptions::new();
                config.optimizer.hash_join_single_partition_threshold = threshold;
                let context = ConfigOnlyContext::new(&config);
                assert_eq!(
                    broadcast::can_collect(&plan, &estimate, None, &config.optimizer, |p| {
                        get_stats(p, &context)
                    }),
                    expected,
                    "{} {kind} {threshold}",
                    plan.name()
                );
            }
        }
    }
    Ok(())
}

#[test]
fn repeated_join_projection_counts_each_copy_of_a_string() -> Result<()> {
    use datafusion::physical_plan::filter::FilterExec;

    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, false),
        Field::new("keep", DataType::Boolean, false),
    ]);
    let mut stats = Statistics::new_unknown(&schema);
    stats.num_rows = Exact(32);
    stats.total_byte_size = Exact(32 * (8 + 512 + 1));
    stats.column_statistics[0].distinct_count = Exact(1);
    let side = || -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(FilterExec::try_new(
            Arc::new(Column::new("keep", 2)),
            Arc::new(StatisticsExec::new(stats.clone(), schema.clone())),
        )?))
    };
    let mut config = ConfigOptions::new();
    config.optimizer.hash_join_single_partition_threshold = 768 * 1024;
    let context = ConfigOnlyContext::new(&config);
    // 32 x 32 matches. A single payload from either side fits, two copies do not.
    for (indices, expected) in [(vec![1], true), (vec![1, 1], false), (vec![4, 4], false)] {
        let plan: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            side()?,
            side()?,
            vec![(Arc::new(Column::new("k", 0)), Arc::new(Column::new("k", 0)))],
            None,
            &JoinType::Inner,
            Some(indices.clone()),
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let mut estimate = Statistics::new_unknown(&plan.schema());
        estimate.num_rows = Inexact(32);
        estimate.total_byte_size = Inexact(32 * 1024);
        assert_eq!(
            broadcast::can_collect(&plan, &estimate, None, &config.optimizer, |p| get_stats(
                p, &context
            )),
            expected,
            "{indices:?}",
        );
    }
    Ok(())
}
