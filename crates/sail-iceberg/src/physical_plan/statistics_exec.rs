// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::{Precision, Statistics};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, internal_datafusion_err, internal_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation,
};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};

/// Transparent pass-through wrapper that overrides table-level column distinct counts
/// on multi-branch Iceberg union scans while keeping each branch's own statistics valid.
#[derive(Debug, Clone)]
pub struct IcebergStatisticsExec {
    input: Arc<dyn ExecutionPlan>,
    distinct_counts: Vec<Precision<usize>>,
}

impl IcebergStatisticsExec {
    pub fn new(input: Arc<dyn ExecutionPlan>, distinct_counts: Vec<Precision<usize>>) -> Self {
        Self {
            input,
            distinct_counts,
        }
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn distinct_counts(&self) -> &[Precision<usize>] {
        &self.distinct_counts
    }
}

impl DisplayAs for IcebergStatisticsExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}", self.name())
    }
}

impl ExecutionPlan for IcebergStatisticsExec {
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

    fn fetch(&self) -> Option<usize> {
        self.input.fetch()
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let child = self.input.with_fetch(limit)?;
        Some(Arc::new(Self::new(child, self.distinct_counts.clone())))
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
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
            internal_datafusion_err!("IcebergStatisticsExec requires exactly one child")
        })?;
        Ok(Arc::new(Self::new(input, self.distinct_counts.clone())))
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let projected_distinct_counts: Vec<Precision<usize>> = projection
            .expr()
            .iter()
            .map(|proj_expr| {
                proj_expr
                    .expr
                    .downcast_ref::<Column>()
                    .and_then(|col| self.distinct_counts.get(col.index()).copied())
                    .unwrap_or(Precision::Absent)
            })
            .collect();
        let new_projection: Arc<dyn ExecutionPlan> =
            Arc::new(ProjectionExec::try_new_with_schema_metadata(
                projection.expr().to_vec(),
                Arc::clone(&self.input),
                projection.schema().as_ref(),
            )?);
        if projected_distinct_counts
            .iter()
            .all(|p| p.get_value().is_none())
        {
            return Ok(Some(new_projection));
        }
        Ok(Some(Arc::new(Self::new(
            new_projection,
            projected_distinct_counts,
        ))))
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        FilterDescription::from_children(parent_filters, &self.children())
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        Ok(FilterPushdownPropagation::if_all(child_pushdown_result))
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
            return internal_err!("IcebergStatisticsExec requires statistics from one child");
        };
        if args.partition().is_some() || self.distinct_counts.is_empty() {
            return Ok(Arc::clone(statistics));
        }
        let mut statistics = statistics.as_ref().clone();
        let total_rows = statistics.num_rows.get_value().copied();
        for (index, column) in statistics.column_statistics.iter_mut().enumerate() {
            let Some(mut ndv) = self
                .distinct_counts
                .get(index)
                .and_then(|p| p.get_value().copied())
            else {
                continue;
            };
            if let Precision::Exact(child_ndv) = column.distinct_count {
                ndv = ndv.min(child_ndv);
            }
            if let (Precision::Exact(min), Precision::Exact(max)) =
                (&column.min_value, &column.max_value)
                && !min.is_null()
                && min == max
            {
                ndv = ndv.min(1);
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
