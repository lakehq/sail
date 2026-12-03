// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::assert_eq_or_internal_err;
use datafusion::common::tree_node::TreeNode;
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::conjunction;
use datafusion::physical_expr::expressions::{Column, DynamicFilterTracking};
use datafusion::physical_expr::utils::split_conjunction;
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterDescription, ChildFilterPushdownResult, ChildPushdownResult, FilterDescription,
    FilterPushdownPhase, FilterPushdownPropagation, PushedDown, PushedDownPredicate,
};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr, replace_children_if_necessary};

pub fn is_volatile_expr(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.exists(|e| Ok(e.is_volatile_node())).unwrap_or(true)
}

fn allow_pushdown_for_expr(expr: &Arc<dyn PhysicalExpr>) -> bool {
    !is_volatile_expr(expr)
}

struct FilteredVec<'a, T> {
    items: Vec<&'a T>,
    original_indices: Vec<usize>,
    total_len: usize,
}

impl<'a, T> FilteredVec<'a, T> {
    fn new<F>(source: &'a [T], predicate: F) -> Self
    where
        F: Fn(&T) -> bool,
    {
        let mut items = Vec::new();
        let mut original_indices = Vec::new();
        for (idx, item) in source.iter().enumerate() {
            if predicate(item) {
                items.push(item);
                original_indices.push(idx);
            }
        }
        Self {
            items,
            original_indices,
            total_len: source.len(),
        }
    }

    fn items(&self) -> &[&'a T] {
        &self.items
    }

    fn len(&self) -> usize {
        self.items.len()
    }

    fn chain_filter_slice<U, F>(&self, source: &'a [U], predicate: F) -> FilteredVec<'a, U>
    where
        F: Fn(&U) -> bool,
    {
        assert_eq!(self.original_indices.len(), source.len());
        let mut items = Vec::new();
        let mut original_indices = Vec::new();
        for (item, &orig_idx) in source.iter().zip(&self.original_indices) {
            if predicate(item) {
                items.push(item);
                original_indices.push(orig_idx);
            }
        }
        FilteredVec {
            items,
            original_indices,
            total_len: self.total_len,
        }
    }

    fn map_results_to_original<R: Clone>(&self, results: Vec<R>, default: R) -> Vec<R> {
        assert_eq!(results.len(), self.original_indices.len());
        let mut mapped = vec![default; self.total_len];
        for (result, &orig_idx) in results.into_iter().zip(&self.original_indices) {
            mapped[orig_idx] = result;
        }
        mapped
    }
}

fn gather_filters_for_node(
    node: &Arc<dyn ExecutionPlan>,
    phase: FilterPushdownPhase,
    parent_filters: Vec<Arc<dyn PhysicalExpr>>,
    config: &ConfigOptions,
) -> Result<(FilterDescription, bool)> {
    // DataFusion 56's `SortPreservingMergeExec` inherits the default `all_unsupported`
    // implementation. When `fetch` is `None`, it is a pure order-preserving pass-through
    // (`CardinalityEffect::Equal`) with identical schema, so filters pass through safely.
    if let Some(spm) = node.downcast_ref::<SortPreservingMergeExec>()
        && spm.fetch().is_none()
    {
        return Ok((
            FilterDescription::from_children(parent_filters, &node.children())?,
            false,
        ));
    }

    // When a 1-consumer shared CTE with a Post-phase dynamic filter is inlined as a
    // `FilterExec`, forward its dynamic conjuncts in the Post pass too.
    if phase == FilterPushdownPhase::Post
        && let Some(filter) = node.downcast_ref::<FilterExec>()
        && filter.fetch().is_none()
        && DynamicFilterTracking::classify(filter.predicate()).contains_dynamic_filter()
    {
        let child_desc = match filter.projection() {
            Some(projection) => {
                let mapping = projection
                    .iter()
                    .enumerate()
                    .map(|(out_idx, &in_idx)| (out_idx, in_idx))
                    .collect();
                ChildFilterDescription::from_child_with_column_mapping(
                    &parent_filters,
                    mapping,
                    filter.input(),
                )?
            }
            None => ChildFilterDescription::from_child(&parent_filters, filter.input())?,
        };
        let conjuncts: Vec<Arc<dyn PhysicalExpr>> = split_conjunction(filter.predicate())
            .into_iter()
            .cloned()
            .collect();
        return Ok((
            FilterDescription::new().with_child(child_desc.with_self_filters(conjuncts)),
            true,
        ));
    }

    Ok((
        node.gather_filters_for_pushdown(phase, parent_filters, config)?,
        false,
    ))
}

fn handle_post_dynamic_filter_exec(
    updated_node: &Arc<dyn ExecutionPlan>,
    child_pushdown_result: ChildPushdownResult,
) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
    let Some(filter) = updated_node.downcast_ref::<FilterExec>() else {
        return Ok(FilterPushdownPropagation::if_all(child_pushdown_result));
    };
    let parent_results: Vec<PushedDown> = child_pushdown_result
        .parent_filters
        .iter()
        .map(|f| f.all())
        .collect();
    let remaining_self: Vec<Arc<dyn PhysicalExpr>> = child_pushdown_result
        .self_filters
        .into_iter()
        .next()
        .unwrap_or_default()
        .into_iter()
        .filter_map(|p| match p.discriminant {
            PushedDown::Yes => None,
            PushedDown::No => Some(p.predicate),
        })
        .collect();

    let new_node: Option<Arc<dyn ExecutionPlan>> = if remaining_self.is_empty() {
        match filter.projection() {
            Some(indices) => {
                let input_schema = filter.input().schema();
                let exprs: Vec<ProjectionExpr> = indices
                    .iter()
                    .map(|&idx| {
                        let field = input_schema.field(idx);
                        ProjectionExpr::new(
                            Arc::new(Column::new(field.name(), idx)),
                            field.name().clone(),
                        )
                    })
                    .collect();
                Some(Arc::new(ProjectionExec::try_new(
                    exprs,
                    Arc::clone(filter.input()),
                )?))
            }
            None => Some(Arc::clone(filter.input())),
        }
    } else {
        let new_pred = conjunction(remaining_self);
        if Arc::ptr_eq(&new_pred, filter.predicate()) {
            None
        } else {
            let projection = filter.projection().as_ref().map(|p| p.to_vec());
            let rebuilt = FilterExecBuilder::new(new_pred, Arc::clone(filter.input()))
                .apply_projection(projection)?
                .with_batch_size(filter.batch_size())
                .with_fetch(filter.fetch())
                .build()?;
            Some(Arc::new(rebuilt))
        }
    };

    let mut prop = FilterPushdownPropagation::with_parent_pushdown_result(parent_results);
    if let Some(new_node) = new_node {
        prop = prop.with_updated_node(new_node);
    }
    Ok(prop)
}

/// Pushes `parent_predicates` through `node` and its descendants, extending DataFusion's
/// `FilterPushdown` with support for `SortPreservingMergeExec` (without `fetch`) and
/// Post-phase dynamic `FilterExec` nodes produced when inlining 1-consumer shared CTEs.
pub fn push_down_filters(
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

    let parent_filtered = FilteredVec::new(&parent_predicates, allow_pushdown_for_expr);
    let parent_items: Vec<Arc<dyn PhysicalExpr>> = parent_filtered
        .items()
        .iter()
        .map(|e| Arc::clone(e))
        .collect();

    let (filter_description, post_dynamic_filter_exec) =
        gather_filters_for_node(node, phase, parent_items, config)?;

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
        .zip(filter_description_parent_filters)
        .zip(filter_description_self_filters)
        .enumerate()
    {
        assert_eq_or_internal_err!(
            parent_filters.len(),
            parent_filtered.len(),
            "Filter pushdown expected {} to return one parent filter result per input filter for child {}",
            node.name(),
            child_idx
        );

        let self_filtered = FilteredVec::new(&self_filters, allow_pushdown_for_expr);
        let num_self_filters = self_filtered.len();
        let mut all_predicates: Vec<Arc<dyn PhysicalExpr>> = self_filtered
            .items()
            .iter()
            .map(|e| Arc::clone(e))
            .collect();

        let parent_filters_for_child = parent_filtered
            .chain_filter_slice(&parent_filters, |filter| {
                matches!(filter.discriminant, PushedDown::Yes)
            });

        for filter in parent_filters_for_child.items() {
            all_predicates.push(Arc::clone(&filter.predicate));
        }

        let num_parent_filters = all_predicates.len() - num_self_filters;

        let result = push_down_filters(&Arc::clone(child), all_predicates, config, phase)?;

        if let Some(new_child) = result.updated_node {
            new_children.push(new_child);
        } else {
            new_children.push(Arc::clone(child));
        }

        let mut all_filters = result.filters;
        assert_eq_or_internal_err!(
            all_filters.len(),
            num_self_filters + num_parent_filters,
            "Filter pushdown did not return the expected number of filters from {}",
            child.name()
        );
        let parent_results = all_filters.split_off(num_self_filters);
        let mapped_self_results =
            self_filtered.map_results_to_original(all_filters, PushedDown::No);

        let self_filter_results: Vec<PushedDownPredicate> = mapped_self_results
            .into_iter()
            .zip(self_filters)
            .map(|(support, filter)| match support {
                PushedDown::Yes => PushedDownPredicate::supported(filter),
                PushedDown::No => PushedDownPredicate::unsupported(filter),
            })
            .collect();

        self_filters_pushdown_supports.push(self_filter_results);

        for support in parent_filter_pushdown_supports.iter_mut() {
            support.push(PushedDown::No);
        }
        let mapped_parent_results =
            parent_filters_for_child.map_results_to_original(parent_results, PushedDown::No);
        for (idx, support) in parent_filter_pushdown_supports.iter_mut().enumerate() {
            support[child_idx] = mapped_parent_results[idx];
        }
    }

    let updated_node = replace_children_if_necessary(Arc::clone(node), new_children)?;

    let child_pushdown_result = ChildPushdownResult {
        parent_filters: parent_predicates
            .into_iter()
            .enumerate()
            .map(|(idx, filter)| ChildFilterPushdownResult {
                filter,
                child_results: parent_filter_pushdown_supports[idx].clone(),
            })
            .collect(),
        self_filters: self_filters_pushdown_supports,
    };

    let mut res = if post_dynamic_filter_exec {
        handle_post_dynamic_filter_exec(&updated_node, child_pushdown_result)?
    } else {
        updated_node.handle_child_pushdown_result(phase, child_pushdown_result, config)?
    };
    if res.updated_node.is_none() && !Arc::ptr_eq(&updated_node, node) {
        res.updated_node = Some(updated_node);
    }
    Ok(res)
}
