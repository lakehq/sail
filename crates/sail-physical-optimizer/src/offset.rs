// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Result, Statistics, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::OrderingRequirements;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::ensure_requirements::EnsureRequirements;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use sail_physical_plan::monotonic_id::MonotonicIdExec;
use sail_physical_plan::seeded_random::SeededRandomExec;

/// Wraps row-position-dependent operators in temporary [`OrderBoundary`] barriers during
/// DataFusion's `EnsureRequirements` pass so downward sort pushdown never reorders their
/// inputs, then removes the barriers immediately afterward.
#[derive(Debug, Default)]
pub struct OffsetSafeRequirements;

impl PhysicalOptimizerRule for OffsetSafeRequirements {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let plan = plan
            .transform_up(|plan| {
                if plan
                    .downcast_ref::<GlobalLimitExec>()
                    .is_some_and(|limit| limit.skip() > 0)
                {
                    Ok(Transformed::yes(Arc::new(OrderBoundary {
                        plan,
                        require_current_ordering: true,
                    })
                        as Arc<dyn ExecutionPlan>))
                } else if plan.is::<SeededRandomExec>() || plan.is::<MonotonicIdExec>() {
                    Ok(Transformed::yes(Arc::new(OrderBoundary {
                        plan,
                        require_current_ordering: false,
                    })
                        as Arc<dyn ExecutionPlan>))
                } else {
                    Ok(Transformed::no(plan))
                }
            })?
            .data;
        let plan = EnsureRequirements::new().optimize(plan, config)?;
        Ok(plan
            .transform_up(|plan| {
                if let Some(boundary) = plan.downcast_ref::<OrderBoundary>() {
                    Ok(Transformed::yes(Arc::clone(&boundary.plan)))
                } else {
                    Ok(Transformed::no(plan))
                }
            })?
            .data)
    }

    fn name(&self) -> &str {
        "EnsureRequirements"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Temporary optimizer boundary removed immediately after `EnsureRequirements`.
///
/// - `require_current_ordering = true` (`GlobalLimitExec` with `skip > 0`): hides
///   `maintains_input_order` so `EnsureRequirements` cannot push a parent sort below the
///   offset, while requiring the offset's current `output_ordering()`.
/// - `require_current_ordering = false` (`SeededRandomExec`, `MonotonicIdExec`): hides
///   `maintains_input_order` during `EnsureRequirements` so a downstream `SortExec` is
///   never pushed below row-order-dependent PRNG or ID generation, without imposing an
///   artificial ordering requirement on naturally ordered leaf scans (any upstream query
///   sort was already guarded by `PreserveQueryOrder` via `OutputRequirementExec`).
#[derive(Debug)]
struct OrderBoundary {
    plan: Arc<dyn ExecutionPlan>,
    require_current_ordering: bool,
}

impl DisplayAs for OrderBoundary {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "OrderBoundary")
    }
}

impl ExecutionPlan for OrderBoundary {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.plan.properties()
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ) -> Result<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.plan]
    }

    // The boundary is not an operator, so no repartition is added between it and the
    // child, and the operator above it sees the row count of the child.
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        match input_stats {
            [input] => Ok(Arc::clone(input)),
            _ => internal_err!("OrderBoundary requires one input"),
        }
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        if self.require_current_ordering {
            vec![
                self.plan
                    .properties()
                    .output_ordering()
                    .cloned()
                    .map(Into::into),
            ]
        } else {
            vec![None]
        }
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
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!("OrderBoundary requires one input");
        }
        Ok(Arc::new(Self {
            plan: children.remove(0),
            require_current_ordering: self.require_current_ordering,
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.plan.execute(partition, context)
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::compute::SortOptions;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::internal_datafusion_err;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, col, lit};
    use datafusion::physical_expr::{Distribution, LexOrdering, PhysicalSortExpr};
    use datafusion::physical_optimizer::output_requirements::OutputRequirementExec;
    use datafusion::physical_plan::displayable;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use sail_function::scalar::math::utils::partition_random::PartitionSeed;
    use sail_physical_plan::seeded_random::SeededRandomExprColumn;

    use super::*;

    #[test]
    fn test_sort_is_never_pushed_below_seeded_random_or_monotonic_id() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(0..10_000))],
        )?;
        let base: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], Arc::clone(&schema), None)?;

        let desc_ord = LexOrdering::new([PhysicalSortExpr::new(
            col("a", &schema)?,
            SortOptions {
                descending: true,
                nulls_first: false,
            },
        )])
        .ok_or_else(|| internal_datafusion_err!("expected non-empty ordering"))?;

        // 1. Downstream SortExec(a DESC) must stay ABOVE MonotonicIdExec and SeededRandomExec.
        let mono_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("mid", DataType::Int64, false),
        ]));
        let mono: Arc<dyn ExecutionPlan> = Arc::new(MonotonicIdExec::try_new(
            Arc::clone(&base),
            "mid".to_string(),
            Arc::clone(&mono_schema),
        )?);
        let rand_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("r", DataType::Float64, false),
        ]));
        let seeded: Arc<dyn ExecutionPlan> = Arc::new(SeededRandomExec::try_new(
            base,
            vec![SeededRandomExprColumn {
                name: "r".to_string(),
                expr: lit(0.5_f64),
                seed: PartitionSeed::Offset,
            }],
            Arc::clone(&rand_schema),
        )?);

        let mut cfg = ConfigOptions::default();
        cfg.execution.target_partitions = 4;

        for (node, node_name) in [(mono, "MonotonicIdExec"), (seeded, "SeededRandomExec")] {
            let sort: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(desc_ord.clone(), node));
            let req = OrderingRequirements::from(desc_ord.clone());
            let root: Arc<dyn ExecutionPlan> = Arc::new(OutputRequirementExec::new(
                sort,
                Some(req),
                Distribution::SinglePartition,
                None,
            ));
            let optimized = OffsetSafeRequirements.optimize(root, &cfg)?;
            let text = displayable(optimized.as_ref()).indent(true).to_string();
            let sort_pos = text
                .find("SortExec")
                .ok_or_else(|| internal_datafusion_err!("missing SortExec in {text}"))?;
            let node_pos = text
                .find(node_name)
                .ok_or_else(|| internal_datafusion_err!("missing {node_name} in {text}"))?;
            assert!(
                sort_pos < node_pos,
                "SortExec must remain above {node_name}:\n{text}"
            );
            assert!(!text.contains("OrderBoundary"), "{text}");
        }

        // 2. Naturally ordered 1-partition DataSourceExec below FilterExec + SeededRandomExec /
        //    MonotonicIdExec must NOT get `preserve_order=true` RoundRobinBatch fan-out, and a
        //    parent requirement matching `[a ASC]` must see the ordering already satisfied
        //    without inserting a redundant SortExec.
        let asc_ord = LexOrdering::new([PhysicalSortExpr::new_default(col("a", &schema)?)])
            .ok_or_else(|| internal_datafusion_err!("expected non-empty ordering"))?;
        let ordered_cfg = MemorySourceConfig::try_new(&[vec![batch]], Arc::clone(&schema), None)?
            .try_with_sort_information(vec![asc_ord.clone()])?;
        let ordered_scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(ordered_cfg);
        let filtered: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(
            Arc::new(BinaryExpr::new(
                col("a", &schema)?,
                Operator::GtEq,
                lit(0_i64),
            )),
            ordered_scan,
        )?);
        let seeded_over_ordered: Arc<dyn ExecutionPlan> = Arc::new(SeededRandomExec::try_new(
            filtered,
            vec![SeededRandomExprColumn {
                name: "r".to_string(),
                expr: lit(0.5_f64),
                seed: PartitionSeed::Offset,
            }],
            rand_schema,
        )?);
        let req_asc = OrderingRequirements::from(asc_ord);
        let root_asc: Arc<dyn ExecutionPlan> = Arc::new(OutputRequirementExec::new(
            seeded_over_ordered,
            Some(req_asc),
            Distribution::UnspecifiedDistribution,
            None,
        ));
        let opt_asc = OffsetSafeRequirements.optimize(root_asc, &cfg)?;
        let text_asc = displayable(opt_asc.as_ref()).indent(true).to_string();
        assert!(!text_asc.contains("preserve_order=true"), "{text_asc}");
        assert!(!text_asc.contains("SortExec"), "{text_asc}");

        Ok(())
    }
}
