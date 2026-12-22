// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::stats::{Precision, Statistics};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, internal_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};

/// Rows synthesized from Iceberg metadata, with conservative physical column statistics.
#[derive(Debug, Clone)]
pub struct IcebergMetadataScanExec {
    input: Arc<dyn ExecutionPlan>,
    distinct_counts: Vec<Precision<usize>>,
}

impl IcebergMetadataScanExec {
    pub fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            input,
            distinct_counts: Vec::new(),
        }
    }

    pub fn with_distinct_counts(mut self, distinct_counts: Vec<Precision<usize>>) -> Self {
        self.distinct_counts = distinct_counts;
        self
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }
}

impl DisplayAs for IcebergMetadataScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}", self.name())
    }
}

impl ExecutionPlan for IcebergMetadataScanExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn supports_limit_pushdown(&self) -> bool {
        true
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
        let [input]: [_; 1] = children.try_into().map_err(|_| {
            datafusion::common::internal_datafusion_err!(
                "IcebergMetadataScanExec requires exactly one child"
            )
        })?;
        Ok(Arc::new(
            Self::new(input).with_distinct_counts(self.distinct_counts.clone()),
        ))
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let [statistics] = input_stats else {
            return internal_err!("IcebergMetadataScanExec requires statistics from one child");
        };
        let mut statistics = statistics.as_ref().clone();
        let total_rows = statistics.num_rows.get_value().copied();
        let allow_table_ndv = args.partition().is_none();
        // Literal projections regenerate exact column statistics. Keep these local to the
        // metadata scan so unsafe CASTs above it cannot be folded by AggregateStatistics.
        statistics.column_statistics = statistics
            .column_statistics
            .into_iter()
            .enumerate()
            .map(|(index, column)| {
                let exact_child_ndv = match column.distinct_count {
                    Precision::Exact(v) => Some(v),
                    _ => None,
                };
                let mut column = column.to_inexact();
                if allow_table_ndv
                    && let Some(mut ndv) = self
                        .distinct_counts
                        .get(index)
                        .and_then(|p| p.get_value().copied())
                {
                    if let Some(child_ndv) = exact_child_ndv {
                        ndv = ndv.min(child_ndv);
                    }
                    if let Some(rows) = total_rows {
                        let non_null = match column.null_count.get_value().copied() {
                            Some(nulls) => rows.saturating_sub(nulls),
                            None => rows,
                        };
                        ndv = ndv.min(non_null);
                    }
                    column.distinct_count = Precision::Inexact(ndv);
                }
                column
            })
            .collect();
        Ok(Arc::new(statistics))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }
}
