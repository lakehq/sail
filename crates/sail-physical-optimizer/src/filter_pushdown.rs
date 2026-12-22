// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/filter_pushdown.rs

//! Filter Pushdown Optimization Process
//!
//! Adapted from DataFusion's `FilterPushdown` to uphold Sail's fallibility barrier so
//! physical filter pushdown never moves fallible predicates ahead of an earlier guard or
//! join boundary (e.g. pushing a strict ANSI `CAST` through a semi-join into a probe-side
//! `FilterExec` where predicates merge in reversed order).
//!
//! The filter pushdown mechanism involves four key steps:
//! 1. **Optimizer Asks Parent for a Filter Pushdown Plan**: The optimizer calls [`ExecutionPlan::gather_filters_for_pushdown`]
//!    on the parent node, passing in parent predicates and phase. The parent node creates a [`FilterDescription`]
//!    by inspecting its logic and children's schemas, determining which filters can be pushed to each child.
//! 2. **Optimizer Executes Pushdown**: The optimizer recursively calls `push_down_filters` in this module on each child,
//!    passing the appropriate filters (`Vec<Arc<dyn PhysicalExpr>>`) for that child.
//! 3. **Optimizer Gathers Results**: The optimizer collects [`FilterPushdownPropagation`] results from children,
//!    containing information about which filters were successfully pushed down vs. unsupported.
//! 4. **Parent Responds**: The optimizer calls [`ExecutionPlan::handle_child_pushdown_result`] on the parent,
//!    passing a [`ChildPushdownResult`] containing the aggregated pushdown outcomes. The parent decides
//!    how to handle filters that couldn't be pushed down (e.g., keep them as FilterExec nodes).
//!
//! [`FilterDescription`]: datafusion::physical_plan::filter_pushdown::FilterDescription

use std::sync::Arc;

use arrow::datatypes::{DataType, Schema};
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{Result, assert_eq_or_internal_err, internal_datafusion_err};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::expressions::{
    BinaryExpr, CastExpr, Literal, NegativeExpr, TryCastExpr,
};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterPushdownResult, ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation,
    PushedDown,
};
use datafusion_expr::Operator;
use sail_common_datafusion::data_type::{
    data_type_contains_map, is_fallible_udf_name, is_infallible_arrow_cast, is_safe_divisor_scalar,
};
use sail_function::scalar::datetime::timestamp_cast::SparkCast;
use sail_function::scalar::math::abs::Abs;
use sail_function::scalar::math::bin::Bin;
use sail_function::scalar::math::ceil_floor::{Ceil, Floor};
use sail_function::scalar::math::negative::Negative;
use sail_function::scalar::math::pmod::Pmod;

/// Attempts to recursively push given filters from the top of the tree into leaves while
/// preventing volatile or fallible filters from bypassing earlier guards.
#[derive(Debug)]
pub struct FilterPushdown {
    phase: FilterPushdownPhase,
    name: String,
}

impl FilterPushdown {
    fn new_with_phase(phase: FilterPushdownPhase) -> Self {
        let name = match phase {
            FilterPushdownPhase::Pre => "FilterPushdown",
            FilterPushdownPhase::Post => "FilterPushdown(Post)",
        }
        .to_string();
        Self { phase, name }
    }

    /// Create a new [`FilterPushdown`] optimizer rule that runs in the pre-optimization phase.
    /// See [`FilterPushdownPhase`] for more details.
    pub fn new() -> Self {
        Self::new_with_phase(FilterPushdownPhase::Pre)
    }

    /// Create a new [`FilterPushdown`] optimizer rule that runs in the post-optimization phase.
    /// See [`FilterPushdownPhase`] for more details.
    pub fn new_post_optimization() -> Self {
        Self::new_with_phase(FilterPushdownPhase::Post)
    }
}

impl Default for FilterPushdown {
    fn default() -> Self {
        Self::new()
    }
}

impl PhysicalOptimizerRule for FilterPushdown {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(
            push_down_filters(&Arc::clone(&plan), vec![], config, self.phase)?
                .updated_node
                .unwrap_or(plan),
        )
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema_check(&self) -> bool {
        true // Filter pushdown does not change the schema of the plan
    }
}

fn push_down_filters(
    node: &Arc<dyn ExecutionPlan>,
    parent_predicates: Vec<Arc<dyn PhysicalExpr>>,
    config: &ConfigOptions,
    phase: FilterPushdownPhase,
) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
    let mut parent_filter_pushdown_supports: Vec<Vec<PushedDown>> =
        vec![vec![]; parent_predicates.len()];

    let children = node.children();
    let mut self_filters_pushdown_supports = Vec::with_capacity(children.len());
    let mut new_children = Vec::with_capacity(children.len());

    // Filter out expressions that are not allowed for pushdown
    let node_schema = node.schema();
    let parent_filtered = FilteredVec::new(&parent_predicates, |expr| {
        allow_pushdown_for_expr(expr, node_schema.as_ref())
    });

    let filter_description =
        node.gather_filters_for_pushdown(phase, parent_filtered.items().to_vec(), config)?;

    let filter_description_parent_filters = filter_description.parent_filters();
    let filter_description_self_filters = filter_description.self_filters();
    assert_eq_or_internal_err!(
        filter_description_parent_filters.len(),
        children.len(),
        "Filter pushdown expected parent filters count to match number of children for node {}",
        node.name()
    );
    assert_eq_or_internal_err!(
        filter_description_self_filters.len(),
        children.len(),
        "Filter pushdown expected self filters count to match number of children for node {}",
        node.name()
    );

    for (child_idx, ((child, parent_filters), self_filters)) in children
        .into_iter()
        .zip(filter_description.parent_filters())
        .zip(filter_description.self_filters())
        .enumerate()
    {
        // Here, `parent_filters` are the predicates which are provided by the parent node of
        // the current node, and tried to be pushed down over the child which the loop points
        // currently. `self_filters` are the predicates which are provided by the current node,
        // and tried to be pushed down over the child similarly.

        assert_eq_or_internal_err!(
            parent_filters.len(),
            parent_filtered.len(),
            "Filter pushdown expected {} to return one parent filter result per input filter for child {}",
            node.name(),
            child_idx
        );

        let child_schema = child.schema();

        // Filter out self_filters that contain volatile or fallible expressions and track indices
        let self_filtered = FilteredVec::new(&self_filters, |expr| {
            allow_pushdown_for_expr(expr, child_schema.as_ref())
        });

        let num_self_filters = self_filtered.len();
        let mut all_predicates = self_filtered.items().to_vec();

        // Apply second filter pass: collect indices of parent filters that can be pushed down.
        // Re-check `allow_pushdown_for_expr` against `child_schema` because nodes like
        // `ProjectionExec` can substitute an alias with a volatile or fallible expression.
        let parent_filters_for_child =
            parent_filtered.chain_filter_slice(&parent_filters, |filter| {
                matches!(filter.discriminant, PushedDown::Yes)
                    && allow_pushdown_for_expr(&filter.predicate, child_schema.as_ref())
            });

        // Add the filtered parent predicates to all_predicates
        let num_parent_filters = parent_filters_for_child.len();
        for filter in parent_filters_for_child.items() {
            all_predicates.push(Arc::clone(&filter.predicate));
        }

        // Any filters that could not be pushed down to a child are marked as not-supported to our parents
        let result = push_down_filters(&Arc::clone(child), all_predicates, config, phase)?;

        if let Some(new_child) = result.updated_node {
            // If we have a filter pushdown result, we need to update our children
            new_children.push(new_child);
        } else {
            // If we don't have a filter pushdown result, we need to update our children
            new_children.push(Arc::clone(child));
        }

        // Our child doesn't know the difference between filters that were passed down
        // from our parents and filters that the current node injected. We need to de-entangle
        // this since we do need to distinguish between them.
        let mut all_filters = result.filters;
        assert_eq_or_internal_err!(
            all_filters.len(),
            num_self_filters + num_parent_filters,
            "Filter pushdown did not return the expected number of filters from {}",
            child.name()
        );
        let parent_filters = all_filters.split_off(num_self_filters);
        // Map the results from filtered self filters back to their original positions using FilteredVec
        let mapped_self_results =
            self_filtered.map_results_to_original(all_filters, PushedDown::No)?;

        // Wrap each result with its corresponding expression
        let self_filter_results: Vec<_> = mapped_self_results
            .into_iter()
            .zip(self_filters)
            .map(|(support, filter)| support.wrap_expression(filter))
            .collect();

        self_filters_pushdown_supports.push(self_filter_results);

        // Start by marking all parent filters as unsupported for this child
        for parent_filter_pushdown_support in parent_filter_pushdown_supports.iter_mut() {
            parent_filter_pushdown_support.push(PushedDown::No);
            assert_eq_or_internal_err!(
                parent_filter_pushdown_support.len(),
                child_idx + 1,
                "Parent filter pushdown supports should have the same length as the number of children"
            );
        }
        // Map results from pushed-down filters back to original parent filter indices
        let mapped_parent_results =
            parent_filters_for_child.map_results_to_original(parent_filters, PushedDown::No)?;

        // Update parent_filter_pushdown_supports with the mapped results
        // mapped_parent_results already has the results at their original indices
        for (support, mapped) in parent_filter_pushdown_supports
            .iter_mut()
            .zip(mapped_parent_results)
        {
            let slot = support.get_mut(child_idx).ok_or_else(|| {
                internal_datafusion_err!(
                    "Filter pushdown missing child slot {child_idx} for node {}",
                    node.name()
                )
            })?;
            *slot = mapped;
        }
    }

    // Re-create this node with new children
    let updated_node = replace_children_if_necessary(Arc::clone(node), new_children)?;

    // TODO: by calling `handle_child_pushdown_result` we are assuming that the
    // `ExecutionPlan` implementation will not change the plan itself.
    // Should we have a separate method for dynamic pushdown that does not allow modifying the plan?
    let mut res = updated_node.handle_child_pushdown_result(
        phase,
        ChildPushdownResult {
            parent_filters: parent_predicates
                .into_iter()
                .zip(parent_filter_pushdown_supports)
                .map(|(parent_filter, child_results)| ChildFilterPushdownResult {
                    filter: parent_filter,
                    child_results,
                })
                .collect(),
            self_filters: self_filters_pushdown_supports,
        },
        config,
    )?;
    // Compare pointers for new_node and node, if they are different we must replace
    // ourselves because of changes in our children.
    if res.updated_node.is_none() && !Arc::ptr_eq(&updated_node, node) {
        res.updated_node = Some(updated_node)
    }
    Ok(res)
}

/// A helper structure for filtering elements from a vector through multiple passes while
/// tracking their original indices, allowing results to be mapped back to the original positions.
struct FilteredVec<T> {
    items: Vec<T>,
    // Chain of index mappings: each Vec maps from current level to previous level
    // index_mappings[0] maps from first filter to original indices
    // index_mappings[1] maps from second filter to first filter indices, etc.
    index_mappings: Vec<Vec<usize>>,
    original_len: usize,
}

impl<T: Clone> FilteredVec<T> {
    /// Creates a new FilteredVec by filtering items based on the given predicate
    fn new<F>(items: &[T], predicate: F) -> Self
    where
        F: Fn(&T) -> bool,
    {
        let mut filtered_items = Vec::with_capacity(items.len());
        let mut original_indices = Vec::with_capacity(items.len());

        for (idx, item) in items.iter().enumerate() {
            if predicate(item) {
                filtered_items.push(item.clone());
                original_indices.push(idx);
            }
        }

        Self {
            items: filtered_items,
            index_mappings: vec![original_indices],
            original_len: items.len(),
        }
    }

    /// Returns a reference to the filtered items
    fn items(&self) -> &[T] {
        &self.items
    }

    /// Returns the number of filtered items
    fn len(&self) -> usize {
        self.items.len()
    }

    /// Maps results from the filtered items back to their original positions
    /// Returns a vector with the same length as the original input, filled with default_value
    /// and updated with results at their original positions
    fn map_results_to_original<R: Clone>(
        &self,
        results: Vec<R>,
        default_value: R,
    ) -> Result<Vec<R>> {
        let mut mapped_results = vec![default_value; self.original_len];

        for (result_idx, result) in results.into_iter().enumerate() {
            let original_idx = self.trace_to_original_index(result_idx)?;
            let slot = mapped_results.get_mut(original_idx).ok_or_else(|| {
                internal_datafusion_err!(
                    "Filter pushdown original index {original_idx} out of bounds for length {}",
                    self.original_len
                )
            })?;
            *slot = result;
        }

        Ok(mapped_results)
    }

    /// Traces a filtered index back to its original index through all filter passes
    fn trace_to_original_index(&self, mut current_idx: usize) -> Result<usize> {
        // Work backwards through the chain of index mappings
        for mapping in self.index_mappings.iter().rev() {
            current_idx = *mapping.get(current_idx).ok_or_else(|| {
                internal_datafusion_err!(
                    "Filter pushdown index {current_idx} out of bounds for mapping of length {}",
                    mapping.len()
                )
            })?;
        }
        Ok(current_idx)
    }

    /// Apply a filter to a new set of items while chaining the index mapping from self (parent)
    /// This is useful when you have filtered items and then get a transformed slice
    /// (e.g., from gather_filters_for_pushdown) that you need to filter again
    fn chain_filter_slice<U: Clone, F>(&self, items: &[U], predicate: F) -> FilteredVec<U>
    where
        F: Fn(&U) -> bool,
    {
        let mut filtered_items = Vec::new();
        let mut filtered_indices = Vec::new();

        for (idx, item) in items.iter().enumerate() {
            if predicate(item) {
                filtered_items.push(item.clone());
                filtered_indices.push(idx);
            }
        }

        // Chain the index mappings from parent (self)
        let mut index_mappings = self.index_mappings.clone();
        index_mappings.push(filtered_indices);

        FilteredVec {
            items: filtered_items,
            index_mappings,
            original_len: self.original_len,
        }
    }
}

fn physical_expr_is_volatile_or_can_fail(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    expr.exists(|node| {
        if node.is_volatile_node() {
            return Ok(true);
        }
        if let Some(func) = node.downcast_ref::<ScalarFunctionExpr>() {
            let udf = func.fun().inner();
            if let Some(spark_cast) = udf.downcast_ref::<SparkCast>() {
                if let [arg] = func.args()
                    && let Ok(arg_dt) = arg.data_type(schema)
                {
                    return Ok(spark_cast.can_fail(&arg_dt));
                }
                return Ok(
                    data_type_contains_map(spark_cast.target_field().data_type())
                        || (!spark_cast.is_try()
                            && !spark_cast.target_field().data_type().is_string()),
                );
            }
            if let Some(abs) = udf.downcast_ref::<Abs>() {
                return Ok(abs.ansi_mode());
            }
            if let Some(neg) = udf.downcast_ref::<Negative>() {
                return Ok(neg.ansi_mode());
            }
            if let Some(pmod) = udf.downcast_ref::<Pmod>() {
                return Ok(pmod.ansi_mode());
            }
            if let Some(ceil) = udf.downcast_ref::<Ceil>() {
                return Ok(ceil.ansi_mode());
            }
            if let Some(floor) = udf.downcast_ref::<Floor>() {
                return Ok(floor.ansi_mode());
            }
            if let Some(bin) = udf.downcast_ref::<Bin>() {
                return Ok(bin.ansi_mode());
            }
            return Ok(is_fallible_udf_name(func.name()));
        }
        if let Some(cast) = node.downcast_ref::<CastExpr>() {
            if data_type_contains_map(cast.cast_type()) {
                return Ok(true);
            }
            return Ok(cast.expr().data_type(schema).map_or(true, |src_dt| {
                !is_infallible_arrow_cast(&src_dt, cast.cast_type())
            }));
        }
        if let Some(try_cast) = node.downcast_ref::<TryCastExpr>() {
            return Ok(data_type_contains_map(try_cast.cast_type()));
        }
        if let Some(binary) = node.downcast_ref::<BinaryExpr>() {
            return Ok(matches!(binary.op(), Operator::Divide | Operator::Modulo)
                && !binary
                    .right()
                    .downcast_ref::<Literal>()
                    .is_some_and(|lit| is_safe_divisor_scalar(lit.value())));
        }
        if let Some(neg) = node.downcast_ref::<NegativeExpr>() {
            return Ok(neg.arg().data_type(schema).map_or(true, |dt| {
                !matches!(
                    dt,
                    DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Null
                )
            }));
        }
        Ok(false)
    })
    .unwrap_or(true)
}

fn allow_pushdown_for_expr(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    !physical_expr_is_volatile_or_can_fail(expr, schema)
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
        assert!(plan.dynamic_expressions_produced().is_empty());
        Ok(())
    }

    #[test]
    fn single_aggregate_filters_remain_enabled() -> Result<()> {
        let plan =
            PostFilterPushdown.optimize(aggregate_plan(false)?, &ConfigOptions::default())?;
        assert_eq!(plan.dynamic_expressions_produced().len(), 1);
        Ok(())
    }
}
