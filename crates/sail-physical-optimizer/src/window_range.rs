// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use sail_physical_plan::window_range::{
    SparkTimestampRangeWindowExec, window_exprs_need_timestamp_range_exec,
};

/// Rewrites `WindowAggExec` and `BoundedWindowAggExec` nodes whose `ORDER BY` carries a
/// [`TimestampRangeOrder`](sail_function::scalar::datetime::timestamp_range_order::TimestampRangeOrder)
/// marker into [`SparkTimestampRangeWindowExec`].
#[derive(Debug, Default)]
pub struct RewriteTimestampRangeWindows;

impl RewriteTimestampRangeWindows {
    pub fn new() -> Self {
        Self
    }
}

impl PhysicalOptimizerRule for RewriteTimestampRangeWindows {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            if let Some(window) = plan.downcast_ref::<WindowAggExec>()
                && window_exprs_need_timestamp_range_exec(window.window_expr(), window.input())
            {
                let can_repartition = !window.partition_keys().is_empty();
                let exec = SparkTimestampRangeWindowExec::try_new(
                    window.window_expr().to_vec(),
                    Arc::clone(window.input()),
                    can_repartition,
                )?;
                return Ok(Transformed::yes(Arc::new(exec)));
            }
            if let Some(window) = plan.downcast_ref::<BoundedWindowAggExec>()
                && window_exprs_need_timestamp_range_exec(window.window_expr(), window.input())
            {
                let can_repartition = !window.partition_keys().is_empty();
                let exec = SparkTimestampRangeWindowExec::try_new(
                    window.window_expr().to_vec(),
                    Arc::clone(window.input()),
                    can_repartition,
                )?;
                return Ok(Transformed::yes(Arc::new(exec)));
            }
            Ok(Transformed::no(plan))
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "RewriteTimestampRangeWindows"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
