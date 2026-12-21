// SPDX-License-Identifier: Apache-2.0

use std::any::Any;
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use sail_physical_plan::spillable_hash_join::SpillableHashJoinExec;

/// Wraps eligible partitioned [`HashJoinExec`] nodes in [`SpillableHashJoinExec`] so that
/// build-side memory exhaustion automatically spills via Grace Hash Join instead of failing
/// with OOM, while keeping the in-memory fast path free of disk I/O.
#[derive(Debug, Default)]
pub struct RewriteSpillableHashJoin;

impl RewriteSpillableHashJoin {
    pub fn new() -> Self {
        Self
    }
}

impl PhysicalOptimizerRule for RewriteSpillableHashJoin {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let transformed = plan.transform_up(|node| {
            let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };
            if *join.partition_mode() != PartitionMode::Partitioned || join.null_aware {
                return Ok(Transformed::no(node));
            }
            // Do not wrap unbounded streaming joins: Grace Hash Join spill consumes the full
            // probe stream before emitting output.
            if join.properties().boundedness.is_unbounded() {
                return Ok(Transformed::no(node));
            }
            // Do not wrap joins whose output ordering upstream operators may depend on:
            // spilling via Grace Hash Join or SMJ fallback does not preserve probe-side order.
            if join.properties().output_ordering().is_some() {
                return Ok(Transformed::no(node));
            }
            let Ok(arc_hj) = Arc::downcast::<HashJoinExec>(node as Arc<dyn Any + Send + Sync>)
            else {
                unreachable!("node already downcast_ref::<HashJoinExec>");
            };
            match SpillableHashJoinExec::try_new(Arc::clone(&arc_hj)) {
                Ok(wrapped) => Ok(Transformed::yes(Arc::new(wrapped))),
                Err(_) => Ok(Transformed::no(arc_hj)),
            }
        })?;
        Ok(transformed.data)
    }

    fn name(&self) -> &str {
        "RewriteSpillableHashJoin"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::compute::SortOptions;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::{JoinType, NullEquality, Result};
    use datafusion::config::ConfigOptions;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use datafusion::physical_plan::sorts::sort::SortExec;
    use sail_physical_plan::spillable_hash_join::SpillableHashJoinExec;

    use super::RewriteSpillableHashJoin;

    fn make_join(
        mode: PartitionMode,
        null_aware: bool,
        sort_right: bool,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let ls = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let rs = Arc::new(Schema::new(vec![Field::new("b", DataType::Int64, true)]));
        let left: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&ls)));
        let mut right: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&rs)));
        if sort_right {
            let ord = LexOrdering::new(vec![PhysicalSortExpr::new(
                col("b", &rs)?,
                SortOptions::default(),
            )])
            .ok_or_else(|| {
                datafusion::common::DataFusionError::Internal("empty ordering".into())
            })?;
            right = Arc::new(SortExec::new(ord, right));
        }
        Ok(Arc::new(HashJoinExec::try_new(
            left,
            right,
            vec![(col("a", &ls)?, col("b", &rs)?)],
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

    #[test]
    fn rewrites_only_eligible_partitioned_joins() -> Result<()> {
        let rule = RewriteSpillableHashJoin::new();
        let cfg = ConfigOptions::default();

        let wrapped = rule.optimize(make_join(PartitionMode::Partitioned, false, false)?, &cfg)?;
        assert!(wrapped.is::<SpillableHashJoinExec>());

        for plan in [
            make_join(PartitionMode::CollectLeft, false, false)?,
            make_join(PartitionMode::CollectLeft, true, false)?,
            make_join(PartitionMode::Partitioned, false, true)?,
        ] {
            let out = rule.optimize(plan, &cfg)?;
            assert!(out.is::<HashJoinExec>());
        }
        Ok(())
    }
}
