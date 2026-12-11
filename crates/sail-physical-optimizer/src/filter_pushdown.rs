// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{JoinType, Result};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::{
    FileScanConfig, FileScanConfigBuilder, FileSource, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{PhysicalExpr, split_conjunction};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, replace_children_if_necessary};

/// Estimate the decoding cost weight of a projected non-filter column.
///
/// Variable-width, decimal, and nested columns are more expensive to decode
/// than fixed-width primitive columns and therefore benefit more from Parquet
/// late materialization (`pushdown_filters`).
fn payload_column_weight(data_type: &DataType) -> usize {
    match data_type {
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _)
        | DataType::List(_)
        | DataType::LargeList(_)
        | DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::FixedSizeList(_, _)
        | DataType::Struct(_)
        | DataType::Map(_, _)
        | DataType::Union(_, _) => 2,
        _ => 1,
    }
}

/// Returns `true` when late materialization (`parquet.pushdown_filters`) is expected
/// to save more decoding work than the `RowSelection` / `predicate_cache` overhead it adds.
///
/// Late materialization only skips decoding *non-filter* (payload) columns. When a scan
/// projects 0 or 1 payload columns (e.g. TPC-H Q6, TPC-DS Q19/Q96, ClickBench Q28),
/// fragmented row skipping and predicate caching typically regress performance relative
/// to bulk decoding.
fn is_late_materialization_profitable(
    scan: &FileScanConfig,
    predicate: &Arc<dyn PhysicalExpr>,
    predicate_on_scan_output: bool,
    min_payload_cols: usize,
    min_payload_weight: usize,
) -> bool {
    let file_schema = scan.file_schema();
    let file_col_count = file_schema.fields().len();
    let projection = scan.file_source.projection();

    let mut filter_file_indices = HashSet::new();
    for col in collect_columns(predicate) {
        if predicate_on_scan_output {
            if let Some(proj) = projection {
                if let Some(proj_expr) = proj.as_ref().get(col.index()) {
                    for inner in collect_columns(&proj_expr.expr) {
                        if inner.index() < file_col_count {
                            filter_file_indices.insert(inner.index());
                        }
                    }
                }
            } else if col.index() < file_col_count {
                filter_file_indices.insert(col.index());
            }
        } else if col.index() < file_col_count
            && file_schema.field(col.index()).name() == col.name()
        {
            filter_file_indices.insert(col.index());
        } else if let Ok(idx) = file_schema.index_of(col.name()) {
            filter_file_indices.insert(idx);
        }
    }
    if filter_file_indices.is_empty() {
        return false;
    }

    let projected_file_indices: Vec<usize> = match projection {
        Some(proj) => proj
            .column_indices()
            .into_iter()
            .filter(|&i| i < file_col_count)
            .collect(),
        None => (0..file_col_count).collect(),
    };

    let mut payload_cols = 0usize;
    let mut payload_weight = 0usize;
    for idx in projected_file_indices {
        if filter_file_indices.contains(&idx) {
            continue;
        }
        payload_cols += 1;
        payload_weight += payload_column_weight(file_schema.field(idx).data_type());
    }

    payload_cols >= min_payload_cols && payload_weight >= min_payload_weight
}

/// Enables Parquet row-level filter pushdown (late materialization) on filtered scans
/// with sufficient non-filter payload columns when `parquet.pushdown_filters` is globally `false`.
///
/// Scans feeding the probe side of an unfiltered `HashJoinExec` are skipped so that
/// post-optimization join dynamic filters do not trigger redundant per-row hash probes
/// while preserving row-group/page min/max metadata pruning.
fn enable_wide_scan_filter_pushdown(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    if config.execution.parquet.pushdown_filters {
        return Ok(plan);
    }
    fn rewrite(
        node: Arc<dyn ExecutionPlan>,
        under_unfiltered_join_probe: bool,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if let Some(join) = node.downcast_ref::<HashJoinExec>() {
            let build_unfiltered = !build_side_is_selective(join.left());
            let left = rewrite(Arc::clone(join.left()), under_unfiltered_join_probe)?;
            let right = rewrite(
                Arc::clone(join.right()),
                under_unfiltered_join_probe || build_unfiltered,
            )?;
            return replace_children_if_necessary(node, vec![left, right]);
        }

        let children = node
            .children()
            .into_iter()
            .map(|child| rewrite(Arc::clone(child), under_unfiltered_join_probe))
            .collect::<Result<Vec<_>>>()?;
        let node = replace_children_if_necessary(node, children)?;

        if under_unfiltered_join_probe {
            return Ok(node);
        }
        let Some(filter) = node.downcast_ref::<FilterExec>() else {
            return Ok(node);
        };
        let Some(source_exec) = filter.input().downcast_ref::<DataSourceExec>() else {
            return Ok(node);
        };
        let Some(scan) = source_exec.data_source().downcast_ref::<FileScanConfig>() else {
            return Ok(node);
        };
        let Some(parquet) = scan.file_source.downcast_ref::<ParquetSource>() else {
            return Ok(node);
        };
        if parquet.table_parquet_options().global.pushdown_filters {
            return Ok(node);
        }
        if !is_late_materialization_profitable(scan, filter.predicate(), true, 2, 3) {
            return Ok(node);
        }
        let updated_parquet = Arc::new(
            parquet
                .clone()
                .with_pushdown_filters(true)
                .with_reorder_filters(true),
        );
        let updated_scan = FileScanConfigBuilder::from(scan.clone())
            .with_source(updated_parquet)
            .build();
        let updated_source: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(updated_scan);
        replace_children_if_necessary(node, vec![updated_source])
    }

    rewrite(plan, false)
}

/// Wraps DataFusion's pre-optimization `FilterPushdown` to adaptively enable
/// Parquet late materialization on filtered wide scans before pushdown runs.
#[derive(Debug)]
pub struct PreFilterPushdown;

impl PhysicalOptimizerRule for PreFilterPushdown {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let plan = enable_wide_scan_filter_pushdown(plan, config)?;
        FilterPushdown::new().optimize(plan, config)
    }

    fn name(&self) -> &str {
        "FilterPushdown"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Returns `true` if `plan` (a `HashJoinExec` build side) contains any selective operation
/// (filter, limit/TopK, semi/anti join, or non-Parquet/filtered source) that can reduce the
/// build-side key domain.
///
/// An unfiltered build side (e.g. full scan of `orders`, `partsupp`, `supplier`, or `item`)
/// contains 100% of the dimension/parent keys, so pushing its `hash_lookup` dynamic filter
/// into a probe-side Parquet `RowFilter` probes the hash table for every row while pruning
/// zero rows.
fn build_side_is_selective(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if plan.is::<FilterExec>()
        || plan.is::<GlobalLimitExec>()
        || plan.is::<LocalLimitExec>()
        || plan
            .downcast_ref::<SortExec>()
            .is_some_and(|sort| sort.fetch().is_some())
    {
        return true;
    }
    if let Some(join) = plan.downcast_ref::<HashJoinExec>()
        && (join.filter().is_some()
            || matches!(
                join.join_type(),
                JoinType::LeftSemi | JoinType::RightSemi | JoinType::LeftAnti | JoinType::RightAnti
            ))
    {
        return true;
    }
    if let Some(source) = plan.downcast_ref::<DataSourceExec>() {
        if let Some(scan) = source.data_source().downcast_ref::<FileScanConfig>()
            && let Some(parquet) = scan.file_source.downcast_ref::<ParquetSource>()
        {
            return parquet.filter().is_some();
        }
        // Conservatively treat non-Parquet sources as potentially selective.
        return true;
    }
    let children = plan.children();
    if children.is_empty() {
        return true;
    }
    children.into_iter().any(build_side_is_selective)
}

/// Collect `expression_id`s of `DynamicFilterPhysicalExpr`s produced by `HashJoinExec`s
/// whose build side has no selective filter.
fn collect_unfiltered_join_dynamic_filter_ids(
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<HashSet<u64>> {
    let mut ids = HashSet::new();
    plan.apply(|node| {
        if let Some(join) = node.downcast_ref::<HashJoinExec>()
            && !build_side_is_selective(join.left())
        {
            for expr in join.dynamic_expressions_produced() {
                if let Some(id) = expr.expression_id() {
                    ids.insert(id);
                }
            }
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    })?;
    Ok(ids)
}

fn classify_unfiltered_dynamic_filters(
    predicate: &Arc<dyn PhysicalExpr>,
    unfiltered_ids: &HashSet<u64>,
) -> (bool, bool) {
    if unfiltered_ids.is_empty() {
        return (false, true);
    }
    let conjuncts = split_conjunction(predicate);
    let mut has_unfiltered = false;
    let mut has_other = false;
    for expr in conjuncts {
        if expr
            .expression_id()
            .is_some_and(|id| unfiltered_ids.contains(&id))
        {
            has_unfiltered = true;
        } else {
            has_other = true;
        }
    }
    (has_unfiltered, has_other)
}

fn optimize_post_pushdown_parquet_scans(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    // Respect explicit user configuration when `parquet.pushdown_filters` is globally enabled.
    if config.execution.parquet.pushdown_filters {
        return Ok(plan);
    }
    let unfiltered_ids = collect_unfiltered_join_dynamic_filter_ids(&plan)?;

    let transformed = plan.transform_up(|node| {
        let Some(source_exec) = node.downcast_ref::<DataSourceExec>() else {
            return Ok(Transformed::no(node));
        };
        let Some(scan) = source_exec.data_source().downcast_ref::<FileScanConfig>() else {
            return Ok(Transformed::no(node));
        };
        let Some(parquet) = scan.file_source.downcast_ref::<ParquetSource>() else {
            return Ok(Transformed::no(node));
        };
        if parquet.table_parquet_options().global.pushdown_filters {
            return Ok(Transformed::no(node));
        }
        let Some(predicate) = parquet.filter() else {
            return Ok(Transformed::no(node));
        };

        let (has_unfiltered, _) = classify_unfiltered_dynamic_filters(&predicate, &unfiltered_ids);
        // Dynamic join filters are still probed by `HashJoinExec` above the scan, so
        // require a higher payload threshold and no unfiltered join dynamic filters
        // before adaptively enabling row-level `RowFilter` pushdown.
        if has_unfiltered || !is_late_materialization_profitable(scan, &predicate, false, 4, 6) {
            return Ok(Transformed::no(node));
        }

        let updated_parquet = parquet
            .clone()
            .with_pushdown_filters(true)
            .with_reorder_filters(true);
        let updated_scan = FileScanConfigBuilder::from(scan.clone())
            .with_source(Arc::new(updated_parquet))
            .build();
        Ok(Transformed::yes(DataSourceExec::from_data_source(
            updated_scan,
        )))
    })?;
    Ok(transformed.data)
}

#[derive(Debug)]
pub struct PostFilterPushdown;

impl PhysicalOptimizerRule for PostFilterPushdown {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut config = config.clone();
        if plan.exists(|node| {
            Ok(node
                .downcast_ref::<AggregateExec>()
                .is_some_and(|aggregate| {
                    aggregate.aggr_expr().len() > 1
                        && !aggregate.dynamic_expressions_produced().is_empty()
                }))
        })? {
            // A NULL-only partition can reset DataFusion's shared MIN bound to NULL.
            // Omitting that bound from a multi-aggregate filter can prune unread minima.
            // TODO: When upgrading to DataFusion 56, verify whether this issue is fixed before
            // removing the workaround: https://github.com/apache/datafusion/issues/25147
            config.optimizer.enable_aggregate_dynamic_filter_pushdown = false;
        }
        let plan = FilterPushdown::new_post_optimization().optimize(plan, &config)?;
        let plan = optimize_post_pushdown_parquet_scans(plan, &config)?;
        crate::mixed_numeric::specialize(plan, &config)
    }

    fn name(&self) -> &str {
        "FilterPushdown(Post)"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::AggregateUDF;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_plan::aggregates::{AggregateMode, PhysicalGroupBy};
    use sail_common_datafusion::min_max::min_max_agg::{Max, Min};

    use super::*;

    fn aggregate_plan(multiple: bool) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, true)]));
        let source = Arc::new(ParquetSource::new(Arc::clone(&schema)));
        let scan = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source).build();
        let functions = if multiple {
            vec![
                Arc::new(AggregateUDF::from(Min::new())),
                Arc::new(AggregateUDF::from(Max::new())),
            ]
        } else {
            vec![Arc::new(AggregateUDF::from(Min::new()))]
        };
        let aggregates = functions
            .into_iter()
            .map(|function| {
                let name = function.name().to_string();
                AggregateExprBuilder::new(function, vec![col("v", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias(name)
                    .build()
                    .map(Arc::new)
            })
            .collect::<Result<Vec<_>>>()?;
        let filters = vec![None; aggregates.len()];
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![]),
            aggregates,
            filters,
            DataSourceExec::from_data_source(scan),
            schema,
        )?))
    }

    #[test]
    fn multi_aggregate_filters_are_not_pushed_down() -> Result<()> {
        let plan = PostFilterPushdown.optimize(aggregate_plan(true)?, &ConfigOptions::default())?;
        let has_dynamic_filter = plan.exists(|node| {
            Ok(node
                .downcast_ref::<DataSourceExec>()
                .and_then(|source| source.data_source().downcast_ref::<FileScanConfig>())
                .and_then(|scan| scan.file_source.downcast_ref::<ParquetSource>())
                .is_some_and(|parquet| parquet.filter().is_some()))
        })?;
        assert!(!has_dynamic_filter);
        Ok(())
    }

    #[test]
    fn late_materialization_profitability_checks_payload_columns() -> Result<()> {
        // 3 columns, all in filter -> 0 payload cols -> not profitable (like TPC-DS Q96)
        let narrow_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]));
        let narrow_config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(Arc::clone(&narrow_schema))),
        )
        .build();
        let pred = col("a", &narrow_schema)?;
        assert!(!is_late_materialization_profitable(
            &narrow_config,
            &pred,
            true,
            2,
            4
        ));

        // 1 filter col + 2 string partition cols -> 0 physical file payload cols -> not profitable
        let part_file_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
        let part_table_schema = datafusion_datasource::TableSchema::builder(part_file_schema)
            .with_table_partition_cols(vec![
                Arc::new(Field::new("p1", DataType::Utf8, true)),
                Arc::new(Field::new("p2", DataType::Utf8, true)),
            ])
            .build();
        let part_config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(part_table_schema)),
        )
        .build();
        let part_scan = DataSourceExec::from_data_source(part_config.clone());
        let part_pred = col("k", &part_scan.schema())?;
        assert!(!is_late_materialization_profitable(
            &part_config,
            &part_pred,
            true,
            2,
            3
        ));

        // 1 filter col + 3 Decimal128 payload cols -> weight 6 >= 4 -> profitable (like TPC-DS Q7/Q27)
        let wide_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("p1", DataType::Decimal128(10, 2), true),
            Field::new("p2", DataType::Decimal128(10, 2), true),
            Field::new("p3", DataType::Decimal128(10, 2), true),
        ]));
        let wide_config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(Arc::clone(&wide_schema))),
        )
        .build();
        let wide_pred = col("k", &wide_schema)?;
        assert!(is_late_materialization_profitable(
            &wide_config,
            &wide_pred,
            false,
            2,
            4
        ));
        assert!(!is_late_materialization_profitable(
            &wide_config,
            &wide_pred,
            false,
            4,
            6
        ));

        // Wide scan with aliased projection outputs (`#0`, `#1`, ...) must still count
        // physical file payload columns for dynamic-filter pushdown.
        use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
        let aliased_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("p1", DataType::Decimal128(10, 2), true),
            Field::new("p2", DataType::Decimal128(10, 2), true),
            Field::new("p3", DataType::Decimal128(10, 2), true),
            Field::new("p4", DataType::Decimal128(10, 2), true),
        ]));
        let proj = ProjectionExprs::new(vec![
            ProjectionExpr::new(col("k", &aliased_schema)?, "#0"),
            ProjectionExpr::new(col("p1", &aliased_schema)?, "#1"),
            ProjectionExpr::new(col("p2", &aliased_schema)?, "#2"),
            ProjectionExpr::new(col("p3", &aliased_schema)?, "#3"),
            ProjectionExpr::new(col("p4", &aliased_schema)?, "#4"),
        ]);
        let aliased_source = ParquetSource::new(Arc::clone(&aliased_schema))
            .try_pushdown_projection(&proj)?
            .ok_or_else(|| datafusion::common::internal_datafusion_err!("projection pushdown"))?;
        let aliased_config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), aliased_source).build();
        let aliased_pred = col("k", &aliased_schema)?;
        assert!(is_late_materialization_profitable(
            &aliased_config,
            &aliased_pred,
            false,
            4,
            6
        ));
        Ok(())
    }

    #[test]
    fn unfiltered_join_dynamic_filter_preserved_when_pushdown_disabled() -> Result<()> {
        use datafusion::physical_plan::joins::PartitionMode;

        let left_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("v", DataType::Int32, true),
        ]));
        let left_scan = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(ParquetSource::new(Arc::clone(&left_schema))),
            )
            .build(),
        );
        let right_scan = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(ParquetSource::new(Arc::clone(&right_schema))),
            )
            .build(),
        );
        let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            left_scan,
            right_scan,
            vec![(col("k", &left_schema)?, col("k", &right_schema)?)],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            datafusion::common::NullEquality::NullEqualsNothing,
            false,
        )?);

        // When global `pushdown_filters` is false and the probe scan is narrow,
        // the dynamic filter pushed to `ParquetSource` must be kept for min/max metadata pruning.
        let config = ConfigOptions::default();
        let optimized = PostFilterPushdown.optimize(join, &config)?;
        let Some(opt_join) = optimized.downcast_ref::<HashJoinExec>() else {
            return datafusion::common::internal_err!("expected HashJoinExec");
        };
        let Some(probe_source) = opt_join.right().downcast_ref::<DataSourceExec>() else {
            return datafusion::common::internal_err!("expected probe DataSourceExec");
        };
        let Some(probe_scan) = probe_source.data_source().downcast_ref::<FileScanConfig>() else {
            return datafusion::common::internal_err!("expected probe FileScanConfig");
        };
        let Some(probe_parquet) = probe_scan.file_source.downcast_ref::<ParquetSource>() else {
            return datafusion::common::internal_err!("expected probe ParquetSource");
        };
        assert!(probe_parquet.filter().is_some());
        assert!(
            !probe_parquet
                .table_parquet_options()
                .global
                .pushdown_filters
        );
        Ok(())
    }
}
