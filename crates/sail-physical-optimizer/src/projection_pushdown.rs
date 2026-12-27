// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Operator, ScalarUDF};
use datafusion::physical_expr::aggregate::AggregateExprBuilder;
use datafusion::physical_expr::expressions::{BinaryExpr, CaseExpr, Column, LambdaVariable};
use datafusion::physical_expr::window::{
    PlainAggregateWindowExpr, SlidingAggregateWindowExpr, StandardWindowExpr,
    StandardWindowFunctionExpr, WindowExpr,
};
use datafusion::physical_expr::{PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::projection_pushdown::ProjectionPushdown;
use datafusion::physical_plan::joins::NestedLoopJoinExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::windows::{
    BoundedWindowAggExec, WindowAggExec, WindowUDFExpr, create_udwf_window_expr,
};
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    PlanProperties, ReplaceChildrenOptions, replace_children_if_necessary,
};
use sail_common_datafusion::fallibility::{
    FallibilityOverrides, ScalarUdfFallibilityArgs, physical_expr_can_fail_with,
};
use sail_common_datafusion::input_file::projection_references_input_file_metadata;
use sail_common_datafusion::session::time_zone::session_ansi_mode;
use sail_common_datafusion::udf::contains_sail_barrier_physical;
use sail_function::scalar::fallibility::{hof_can_fail_override, udf_can_fail_override};
use sail_function::window::FirstLastValue;
use sail_python_udf::udf::pyspark_udf_can_fail;

fn combined_udf_can_fail_override(
    udf: &ScalarUDF,
    args: &ScalarUdfFallibilityArgs<'_>,
) -> Option<bool> {
    pyspark_udf_can_fail(udf, args).or_else(|| udf_can_fail_override(udf, args))
}

pub(crate) fn physical_fallibility_overrides() -> FallibilityOverrides {
    FallibilityOverrides {
        scalar_udf: Some(combined_udf_can_fail_override),
        higher_order_udf: Some(hof_can_fail_override),
    }
}

/// Runs projection pushdown without crossing lambda schemas or file-context boundaries.
#[derive(Debug, Default)]
pub struct ContextSafeProjectionPushdown {
    datafusion_projection_pushdown: ProjectionPushdown,
}

impl ContextSafeProjectionPushdown {
    pub fn new() -> Self {
        Self::default()
    }
}

impl PhysicalOptimizerRule for ContextSafeProjectionPushdown {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let ansi_mode = session_ansi_mode(config);
        let plan = plan
            .transform_up(|node| install_optimizer_boundary(node, ansi_mode))
            .map(|result| result.data)?;
        let plan = self.datafusion_projection_pushdown.optimize(plan, config)?;
        plan.transform_up(remove_optimizer_boundary)
            .map(|result| result.data)
    }

    fn name(&self) -> &str {
        self.datafusion_projection_pushdown.name()
    }

    fn schema_check(&self) -> bool {
        self.datafusion_projection_pushdown.schema_check()
    }
}

fn install_optimizer_boundary(
    plan: Arc<dyn ExecutionPlan>,
    ansi_mode: bool,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    // A projection can reach this sort through other projections or filters during
    // pushdown, so guard the sort itself rather than only its original parent.
    if plan.is::<SortExec>() {
        return Ok(Transformed::yes(Arc::new(ProjectionBoundaryExec::new(
            plan,
            ProjectionBoundary::InputFileMetadata,
        ))));
    }
    if plan.is::<WindowAggExec>() || plan.is::<BoundedWindowAggExec>() {
        return Ok(Transformed::yes(Arc::new(WindowFilterProjectionExec::new(
            plan,
        ))));
    }
    if let Some(join) = plan.downcast_ref::<NestedLoopJoinExec>()
        && let Some(filter) = join.filter()
        && (expression_contains_lambda_variable(filter.expression())?
            || join_filter_has_conditional_fallible_branch(
                filter.expression(),
                filter.schema(),
                ansi_mode,
            )?)
    {
        return Ok(Transformed::yes(Arc::new(
            LambdaJoinFilterBoundaryExec::new(plan),
        )));
    }

    let Some(projection) = plan.downcast_ref::<ProjectionExec>() else {
        return Ok(Transformed::no(plan));
    };
    if !projection_contains_lambda_variable(projection)? {
        return Ok(Transformed::no(plan));
    }

    let boundary: Arc<dyn ExecutionPlan> = Arc::new(ProjectionBoundaryExec::new(
        Arc::clone(projection.input()),
        ProjectionBoundary::Lambda,
    ));
    let plan = replace_children_if_necessary(plan, vec![boundary])?;
    Ok(Transformed::yes(plan))
}

fn remove_optimizer_boundary(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    if let Some(boundary) = plan.downcast_ref::<WindowFilterProjectionExec>() {
        return Ok(Transformed::yes(Arc::clone(&boundary.window)));
    }
    if let Some(boundary) = plan.downcast_ref::<LambdaJoinFilterBoundaryExec>() {
        return Ok(Transformed::yes(Arc::clone(&boundary.join)));
    }
    let Some(boundary) = plan.downcast_ref::<ProjectionBoundaryExec>() else {
        return Ok(Transformed::no(plan));
    };
    Ok(Transformed::yes(Arc::clone(&boundary.input)))
}

fn expression_contains_lambda_variable(expression: &Arc<dyn PhysicalExpr>) -> Result<bool> {
    expression.exists(|expression| Ok(expression.is::<LambdaVariable>()))
}

fn join_filter_has_conditional_fallible_branch(
    expression: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
) -> Result<bool> {
    if contains_sail_barrier_physical(expression) {
        return Ok(true);
    }
    let overrides = physical_fallibility_overrides();
    expression.exists(|node| {
        let is_conditional = node.is::<CaseExpr>()
            || node
                .downcast_ref::<BinaryExpr>()
                .is_some_and(|b| matches!(b.op(), Operator::And | Operator::Or));
        Ok(is_conditional && physical_expr_can_fail_with(node, schema, ansi_mode, overrides, None))
    })
}

fn projection_contains_lambda_variable(projection: &ProjectionExec) -> Result<bool> {
    for projection_expr in projection.expr() {
        if expression_contains_lambda_variable(&projection_expr.expr)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Hides a lambda-bearing nested-loop join from DataFusion's join-filter
/// projection pushdown while keeping its children visible to the optimizer.
#[derive(Debug)]
struct LambdaJoinFilterBoundaryExec {
    join: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

impl LambdaJoinFilterBoundaryExec {
    fn new(join: Arc<dyn ExecutionPlan>) -> Self {
        let properties = Arc::clone(join.properties());
        Self { join, properties }
    }
}

impl DisplayAs for LambdaJoinFilterBoundaryExec {
    fn fmt_as(
        &self,
        _format: DisplayFormatType,
        formatter: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        write!(formatter, "LambdaJoinFilterBoundaryExec")
    }
}

impl ExecutionPlan for LambdaJoinFilterBoundaryExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        self.join.maintains_input_order()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.join.children()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.join.apply_expressions(f)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let join = Arc::clone(&self.join).replace_children(children, options)?;
        Ok(Arc::new(Self::new(join)))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.join.execute(partition, context)
    }
}

#[derive(Debug, Clone, Copy)]
enum ProjectionBoundary {
    Lambda,
    InputFileMetadata,
}

/// A transient boundary protecting positional lambda variables or source metadata.
/// Metadata boundaries still delegate ordinary projection swaps to the wrapped node.
#[derive(Debug)]
struct ProjectionBoundaryExec {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
    boundary: ProjectionBoundary,
}

impl ProjectionBoundaryExec {
    fn new(input: Arc<dyn ExecutionPlan>, boundary: ProjectionBoundary) -> Self {
        let properties = Arc::clone(input.properties());
        Self {
            input,
            properties,
            boundary,
        }
    }
}

impl DisplayAs for ProjectionBoundaryExec {
    fn fmt_as(
        &self,
        _format: DisplayFormatType,
        formatter: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        write!(formatter, "ProjectionBoundaryExec")
    }
}

impl ExecutionPlan for ProjectionBoundaryExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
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

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!(
                "{} expects exactly one child, got {}",
                self.name(),
                children.len()
            );
        }
        Ok(Arc::new(Self::new(children.swap_remove(0), self.boundary)))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if matches!(self.boundary, ProjectionBoundary::Lambda)
            || projection_references_input_file_metadata(projection.projection_expr())
        {
            return Ok(None);
        }
        Ok(self
            .input
            .try_swapping_with_projection(projection)?
            .map(|input| Arc::new(Self::new(input, self.boundary)) as Arc<dyn ExecutionPlan>))
    }
}

/// Wraps [`WindowAggExec`] and [`BoundedWindowAggExec`] during [`ContextSafeProjectionPushdown`]
/// so any narrowing `ProjectionExec` above a window pushes unused columns below the window while
/// preserving and remapping all window arguments (including trailing `FILTER (WHERE ...)`
/// predicate arguments on [`FilteredAggregateUDF`] and [`FirstLastValue`]), `PARTITION BY`,
/// and `ORDER BY` expressions.
#[derive(Debug)]
struct WindowFilterProjectionExec {
    window: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

impl WindowFilterProjectionExec {
    fn new(window: Arc<dyn ExecutionPlan>) -> Self {
        let properties = Arc::clone(window.properties());
        Self { window, properties }
    }
}

impl DisplayAs for WindowFilterProjectionExec {
    fn fmt_as(
        &self,
        _format: DisplayFormatType,
        formatter: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        write!(formatter, "WindowFilterProjectionExec")
    }
}

fn mark_expr_input_cols(expr: &Arc<dyn PhysicalExpr>, required: &mut [bool]) -> Result<()> {
    expr.apply(|node| {
        if let Some(col) = node.downcast_ref::<Column>()
            && let Some(slot) = required.get_mut(col.index())
        {
            *slot = true;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

fn remap_expr_columns(
    expr: &Arc<dyn PhysicalExpr>,
    map_idx: &dyn Fn(usize) -> Option<usize>,
) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    let mut valid = true;
    let transformed = Arc::clone(expr).transform_up(|node| {
        if let Some(col) = node.downcast_ref::<Column>() {
            if let Some(new_idx) = map_idx(col.index()) {
                if new_idx == col.index() {
                    return Ok(Transformed::no(node));
                }
                return Ok(Transformed::yes(
                    Arc::new(Column::new(col.name(), new_idx)) as Arc<dyn PhysicalExpr>
                ));
            }
            valid = false;
        }
        Ok(Transformed::no(node))
    })?;
    Ok(valid.then_some(transformed.data))
}

fn remap_sort_exprs(
    sort_exprs: &[PhysicalSortExpr],
    map_idx: &dyn Fn(usize) -> Option<usize>,
) -> Result<Option<Vec<PhysicalSortExpr>>> {
    let mut out = Vec::with_capacity(sort_exprs.len());
    for se in sort_exprs {
        let Some(expr) = remap_expr_columns(&se.expr, map_idx)? else {
            return Ok(None);
        };
        out.push(PhysicalSortExpr::new(expr, se.options));
    }
    Ok(Some(out))
}

fn can_remap_window_udf(window_udf: &WindowUDFExpr) -> bool {
    let inner_any: &dyn std::any::Any = window_udf.fun().inner().as_ref();
    window_udf.args().is_empty() || inner_any.is::<FirstLastValue>()
}

fn remap_single_window_expr(
    we: &Arc<dyn WindowExpr>,
    new_input_schema: &Arc<Schema>,
    map_idx: &dyn Fn(usize) -> Option<usize>,
) -> Result<Option<Arc<dyn WindowExpr>>> {
    let Some(remapped_partition_by) = we
        .partition_by()
        .iter()
        .map(|e| remap_expr_columns(e, map_idx))
        .collect::<Result<Option<Vec<_>>>>()?
    else {
        return Ok(None);
    };
    let Some(remapped_order_by) = remap_sort_exprs(we.order_by(), map_idx)? else {
        return Ok(None);
    };

    let any = we.as_any();
    if let Some(plain) = any.downcast_ref::<PlainAggregateWindowExpr>() {
        let aggr = plain.get_aggregate_expr();
        let Some(remapped_args) = aggr
            .expressions()
            .iter()
            .map(|e| remap_expr_columns(e, map_idx))
            .collect::<Result<Option<Vec<_>>>>()?
        else {
            return Ok(None);
        };
        let Some(remapped_aggr_order_bys) = remap_sort_exprs(aggr.order_bys(), map_idx)? else {
            return Ok(None);
        };
        let built = AggregateExprBuilder::new(Arc::new(aggr.fun().clone()), remapped_args)
            .schema(Arc::clone(new_input_schema))
            .alias(aggr.name().to_string())
            .order_by(remapped_aggr_order_bys)
            .with_ignore_nulls(aggr.ignore_nulls())
            .with_distinct(aggr.is_distinct())
            .with_reversed(aggr.is_reversed())
            .build()?;
        if built.field() != aggr.field() {
            return Ok(None);
        }
        Ok(Some(Arc::new(PlainAggregateWindowExpr::new(
            Arc::new(built),
            &remapped_partition_by,
            &remapped_order_by,
            Arc::clone(plain.get_window_frame()),
            None,
        ))))
    } else if let Some(sliding) = any.downcast_ref::<SlidingAggregateWindowExpr>() {
        let aggr = sliding.get_aggregate_expr();
        let Some(remapped_args) = aggr
            .expressions()
            .iter()
            .map(|e| remap_expr_columns(e, map_idx))
            .collect::<Result<Option<Vec<_>>>>()?
        else {
            return Ok(None);
        };
        let Some(remapped_aggr_order_bys) = remap_sort_exprs(aggr.order_bys(), map_idx)? else {
            return Ok(None);
        };
        let built = AggregateExprBuilder::new(Arc::new(aggr.fun().clone()), remapped_args)
            .schema(Arc::clone(new_input_schema))
            .alias(aggr.name().to_string())
            .order_by(remapped_aggr_order_bys)
            .with_ignore_nulls(aggr.ignore_nulls())
            .with_distinct(aggr.is_distinct())
            .with_reversed(aggr.is_reversed())
            .build()?;
        if built.field() != aggr.field() {
            return Ok(None);
        }
        Ok(Some(Arc::new(SlidingAggregateWindowExpr::new(
            Arc::new(built),
            &remapped_partition_by,
            &remapped_order_by,
            Arc::clone(sliding.get_window_frame()),
            None,
        ))))
    } else if let Some(std_expr) = any.downcast_ref::<StandardWindowExpr>()
        && let Some(window_udf) = std_expr
            .get_standard_func_expr()
            .as_any()
            .downcast_ref::<WindowUDFExpr>()
        && can_remap_window_udf(window_udf)
    {
        let Some(remapped_args) = window_udf
            .args()
            .iter()
            .map(|e| remap_expr_columns(e, map_idx))
            .collect::<Result<Option<Vec<_>>>>()?
        else {
            return Ok(None);
        };
        let inner_any: &dyn std::any::Any = window_udf.fun().inner().as_ref();
        let ignore_nulls = inner_any
            .downcast_ref::<FirstLastValue>()
            .is_some_and(|f| f.ignore_nulls());
        let std_fn = create_udwf_window_expr(
            window_udf.fun(),
            &remapped_args,
            new_input_schema.as_ref(),
            window_udf.name().to_string(),
            ignore_nulls,
        )?;
        if std_fn.field()? != window_udf.field()? {
            return Ok(None);
        }
        Ok(Some(Arc::new(StandardWindowExpr::new(
            std_fn,
            &remapped_partition_by,
            &remapped_order_by,
            Arc::clone(std_expr.get_window_frame()),
        ))))
    } else {
        Ok(None)
    }
}

impl ExecutionPlan for WindowFilterProjectionExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        self.window.maintains_input_order()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.window.children()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.window.apply_expressions(f)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let window = Arc::clone(&self.window).replace_children(children, options)?;
        Ok(Arc::new(Self::new(window)))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.window.execute(partition, context)
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let (window_exprs, input) = if let Some(w) = self.window.downcast_ref::<WindowAggExec>() {
            (w.window_expr(), w.input())
        } else if let Some(bw) = self.window.downcast_ref::<BoundedWindowAggExec>() {
            (bw.window_expr(), bw.input())
        } else {
            return Ok(None);
        };
        let input_schema = input.schema();
        let input_len = input_schema.fields().len();
        if input_len == 0 || window_exprs.is_empty() {
            return Ok(None);
        }

        let mut required_input_cols = vec![false; input_len];
        for proj_expr in projection.expr() {
            mark_expr_input_cols(&proj_expr.expr, &mut required_input_cols)?;
        }
        for we in window_exprs {
            let any = we.as_any();
            for p in we.partition_by() {
                mark_expr_input_cols(p, &mut required_input_cols)?;
            }
            for o in we.order_by() {
                mark_expr_input_cols(&o.expr, &mut required_input_cols)?;
            }
            if let Some(plain) = any.downcast_ref::<PlainAggregateWindowExpr>() {
                for a in plain.get_aggregate_expr().expressions() {
                    mark_expr_input_cols(&a, &mut required_input_cols)?;
                }
                for o in plain.get_aggregate_expr().order_bys() {
                    mark_expr_input_cols(&o.expr, &mut required_input_cols)?;
                }
            } else if let Some(sliding) = any.downcast_ref::<SlidingAggregateWindowExpr>() {
                for a in sliding.get_aggregate_expr().expressions() {
                    mark_expr_input_cols(&a, &mut required_input_cols)?;
                }
                for o in sliding.get_aggregate_expr().order_bys() {
                    mark_expr_input_cols(&o.expr, &mut required_input_cols)?;
                }
            } else if let Some(std_expr) = any.downcast_ref::<StandardWindowExpr>()
                && let Some(window_udf) = std_expr
                    .get_standard_func_expr()
                    .as_any()
                    .downcast_ref::<WindowUDFExpr>()
                && can_remap_window_udf(window_udf)
            {
                for a in window_udf.args() {
                    mark_expr_input_cols(a, &mut required_input_cols)?;
                }
            } else {
                return Ok(None);
            }
        }

        let kept_indices: Vec<usize> = required_input_cols
            .iter()
            .enumerate()
            .filter_map(|(i, &keep)| keep.then_some(i))
            .collect();
        if kept_indices.is_empty() || kept_indices.len() == input_len {
            return Ok(None);
        }

        let mut old_to_new = vec![None; input_len];
        let mut child_proj_exprs = Vec::with_capacity(kept_indices.len());
        for (new_idx, &old_idx) in kept_indices.iter().enumerate() {
            let Some(slot) = old_to_new.get_mut(old_idx) else {
                return Ok(None);
            };
            *slot = Some(new_idx);
            let Some(field) = input_schema.fields().get(old_idx) else {
                return Ok(None);
            };
            child_proj_exprs.push(ProjectionExpr::new(
                Arc::new(Column::new(field.name(), old_idx)),
                field.name().clone(),
            ));
        }

        let new_input: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            child_proj_exprs,
            Arc::clone(input),
        )?);
        let new_input_schema = new_input.schema();
        let map_input_col = |idx: usize| old_to_new.get(idx).copied().flatten();

        let mut new_window_exprs = Vec::with_capacity(window_exprs.len());
        for we in window_exprs {
            let Some(remapped) = remap_single_window_expr(we, &new_input_schema, &map_input_col)?
            else {
                return Ok(None);
            };
            new_window_exprs.push(remapped);
        }

        let rebuilt_window: Arc<dyn ExecutionPlan> =
            if let Some(w) = self.window.downcast_ref::<WindowAggExec>() {
                Arc::new(WindowAggExec::try_new(
                    new_window_exprs,
                    Arc::clone(&new_input),
                    !w.partition_keys().is_empty(),
                )?)
            } else if let Some(bw) = self.window.downcast_ref::<BoundedWindowAggExec>() {
                Arc::new(
                    BoundedWindowAggExec::try_new(
                        new_window_exprs,
                        Arc::clone(&new_input),
                        bw.input_order_mode.clone(),
                        !bw.partition_keys().is_empty(),
                    )?
                    .with_state_observer(bw.state_observer().cloned())?,
                )
            } else {
                return Ok(None);
            };

        if let Some(Some(req)) = rebuilt_window.required_input_ordering().into_iter().next() {
            let (alts, _soft) = req.into_alternatives();
            let mut satisfied = false;
            for alt in alts {
                if new_input
                    .equivalence_properties()
                    .ordering_satisfy_requirement(alt)?
                {
                    satisfied = true;
                    break;
                }
            }
            if !satisfied {
                return Ok(None);
            }
        }

        let new_input_len = kept_indices.len();
        let map_parent_col = |idx: usize| {
            if idx < input_len {
                old_to_new.get(idx).copied().flatten()
            } else {
                Some(new_input_len + (idx - input_len))
            }
        };
        let mut new_parent_exprs = Vec::with_capacity(projection.expr().len());
        for pe in projection.expr() {
            let Some(remapped) = remap_expr_columns(&pe.expr, &map_parent_col)? else {
                return Ok(None);
            };
            new_parent_exprs.push(ProjectionExpr::new(remapped, pe.alias.clone()));
        }

        let wrapped_window: Arc<dyn ExecutionPlan> = Arc::new(Self::new(rebuilt_window));
        let rebuilt_parent = ProjectionExec::try_new_with_schema_metadata(
            new_parent_exprs,
            wrapped_window,
            projection.schema().as_ref(),
        )?;
        Ok(Some(Arc::new(rebuilt_parent)))
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::{DFSchema, ScalarValue};
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::functions::expr_fn::{concat, input_file_name};
    use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
    use datafusion::logical_expr::{Expr, ScalarUDF, cast, col, lit};
    use datafusion::optimizer::simplify_expressions::{ExprSimplifier, SimplifyContext};
    use datafusion::physical_expr::execution_props::ExecutionProps;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::projection::ProjectionExpr;
    use datafusion_physical_expr::create_physical_exprs;
    use sail_common_datafusion::input_file::{InputFileBlockLengthFunc, InputFileBlockStartFunc};
    use sail_function::scalar::conditional::coalesce::CoalesceFunc;

    use super::*;
    use crate::input_file_name::{
        PushDownInputFileMetadata, RewriteInputFileMetadataFallback, WrapInputFileMetadataSource,
    };

    fn sorted_scan() -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("x", DataType::Int64, false),
            Field::new("y", DataType::Int64, false),
        ]));
        let scan = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(schema)),
        )
        .build();
        Arc::new(SortExec::new(
            LexOrdering::new(vec![PhysicalSortExpr::new_default(Arc::new(Column::new(
                "id", 0,
            )))])
            .unwrap(),
            DataSourceExec::from_data_source(scan),
        ))
    }

    fn physical_expressions(
        input: &Arc<dyn ExecutionPlan>,
        expr: &[Expr],
    ) -> Result<Vec<Arc<dyn PhysicalExpr>>> {
        let schema = Arc::new(DFSchema::try_from(input.schema())?);
        let simplifier = ExprSimplifier::new(
            SimplifyContext::builder()
                .with_schema(Arc::clone(&schema))
                .build(),
        );
        let expr = expr
            .iter()
            .cloned()
            .map(|expr| simplifier.simplify(expr))
            .collect::<Result<Vec<_>>>()?;
        create_physical_exprs(
            &expr,
            &schema,
            &ExecutionProps::default(),
            &PhysicalPlanningContext::default(),
        )
    }

    #[test]
    fn metadata_narrowing_stays_above_sort() -> Result<()> {
        let sum = col("x") + col("y");
        let cases = [
            (
                concat(vec![
                    ScalarUDF::from(CoalesceFunc::new()).call(vec![input_file_name(), lit("")]),
                    lit(":"),
                    cast(sum.clone(), DataType::Utf8),
                ]),
                ScalarValue::Utf8(Some(":110".to_string())),
            ),
            (
                ScalarUDF::from(InputFileBlockStartFunc::new()).call(vec![]) + sum.clone(),
                ScalarValue::Int64(Some(109)),
            ),
            (
                ScalarUDF::from(InputFileBlockLengthFunc::new()).call(vec![]) + sum,
                ScalarValue::Int64(Some(109)),
            ),
        ];
        for (expr, expected) in cases {
            for with_filter in [false, true] {
                let mut input = sorted_scan();
                if with_filter {
                    let predicate =
                        physical_expressions(&input, &[col("id").gt(lit(0_i64))])?.remove(0);
                    input = Arc::new(FilterExec::try_new(predicate, input)?);
                }
                let expressions = physical_expressions(&input, &[col("id"), expr.clone()])?;
                let plan: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
                    expressions
                        .into_iter()
                        .zip(["id", "value"])
                        .map(|(expr, name)| ProjectionExpr::new(expr, name)),
                    input,
                )?);
                let config = ConfigOptions::default();
                let plan = WrapInputFileMetadataSource::new().optimize(plan, &config)?;
                let plan = PushDownInputFileMetadata::new().optimize(plan, &config)?;
                let mut metadata_projections = 0;
                plan.apply(|node| {
                    assert!(!node.is::<ProjectionBoundaryExec>());
                    if let Some(projection) = node.downcast_ref::<ProjectionExec>()
                        && projection_references_input_file_metadata(projection.projection_expr())
                    {
                        metadata_projections += 1;
                        assert!(
                            projection
                                .input()
                                .exists(|node| Ok(node.is::<SortExec>()))?
                        );
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
                assert_eq!(metadata_projections, 1);
                let fallback = RewriteInputFileMetadataFallback::new().optimize(plan, &config)?;
                fallback.apply(|node| {
                    if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
                        let batch = RecordBatch::try_new(
                            projection.input().schema(),
                            vec![
                                Arc::new(Int64Array::from(vec![1])),
                                Arc::new(Int64Array::from(vec![10])),
                                Arc::new(Int64Array::from(vec![100])),
                            ],
                        )?;
                        let value = projection.expr()[1].expr.evaluate(&batch)?.into_array(1)?;
                        assert_eq!(ScalarValue::try_from_array(&value, 0)?, expected);
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
        }
        Ok(())
    }

    #[test]
    fn ordinary_narrowing_still_crosses_sort() -> Result<()> {
        let input = sorted_scan();
        let expr = physical_expressions(&input, &[col("id"), col("x") + col("y")])?;
        let plan: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            expr.into_iter()
                .zip(["id", "value"])
                .map(|(expr, name)| ProjectionExpr::new(expr, name)),
            input,
        )?);
        let optimized =
            ContextSafeProjectionPushdown::new().optimize(plan, &ConfigOptions::default())?;
        assert!(optimized.is::<SortExec>());
        optimized.apply(|node| {
            assert!(!node.is::<ProjectionBoundaryExec>());
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(())
    }
}
