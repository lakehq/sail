// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/filter_pushdown.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use std::sync::Arc;

use datafusion::common::tree_node::TreeNode;
use datafusion::common::{Result, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterPushdownResult, ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation,
    PushedDown,
};
use datafusion::physical_plan::{ExecutionPlan, replace_children_if_necessary};

/// Pushes post-optimization dynamic filters (TopK `SortExec`, `HashJoinExec`, `AggregateExec`)
/// down into supporting `ExecutionPlan` leaves such as `DataSourceExec` using DataFusion
/// `ExecutionPlan` filter-pushdown hooks without invoking `PhysicalOptimizerRule`.
pub(crate) fn push_down_dynamic_filters(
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
        // A NULL-only partition can reset DataFusion shared MIN bound to NULL.
        config.optimizer.enable_aggregate_dynamic_filter_pushdown = false;
    }
    let result = push_down_rec(&plan, Vec::new(), &config, FilterPushdownPhase::Post)?;
    Ok(result.updated_node.unwrap_or(plan))
}

fn allow_pushdown_for_expr(expr: &Arc<dyn PhysicalExpr>) -> bool {
    !expr
        .exists(|node| Ok(node.is_volatile_node()))
        .unwrap_or(true)
}

fn push_down_rec(
    node: &Arc<dyn ExecutionPlan>,
    parent_predicates: Vec<Arc<dyn PhysicalExpr>>,
    config: &ConfigOptions,
    phase: FilterPushdownPhase,
) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
    let children = node.children();
    let mut parent_filter_supports: Vec<Vec<PushedDown>> = vec![vec![]; parent_predicates.len()];
    let mut self_filters_supports = Vec::with_capacity(children.len());
    let mut new_children = Vec::with_capacity(children.len());

    let mut parent_allowed = Vec::new();
    let mut parent_orig_indices = Vec::new();
    for (idx, expr) in parent_predicates.iter().enumerate() {
        if allow_pushdown_for_expr(expr) {
            parent_allowed.push(Arc::clone(expr));
            parent_orig_indices.push(idx);
        }
    }

    let filter_description =
        node.gather_filters_for_pushdown(phase, parent_allowed.clone(), config)?;
    let desc_parent_filters = filter_description.parent_filters();
    let desc_self_filters = filter_description.self_filters();
    if desc_parent_filters.len() != children.len() || desc_self_filters.len() != children.len() {
        return internal_err!(
            "Filter pushdown expected filter counts to match children for {}",
            node.name()
        );
    }

    for (child_idx, ((child, child_parent_filters), child_self_filters)) in children
        .into_iter()
        .zip(desc_parent_filters)
        .zip(desc_self_filters)
        .enumerate()
    {
        if child_parent_filters.len() != parent_allowed.len() {
            return internal_err!(
                "Filter pushdown expected {} parent filter entries for child {} of {}",
                parent_allowed.len(),
                child_idx,
                node.name()
            );
        }

        let mut self_allowed = Vec::new();
        let mut self_orig_indices = Vec::new();
        for (idx, expr) in child_self_filters.iter().enumerate() {
            if allow_pushdown_for_expr(expr) {
                self_allowed.push(Arc::clone(expr));
                self_orig_indices.push(idx);
            }
        }
        let num_self = self_allowed.len();

        let mut all_predicates = self_allowed;
        let mut pushed_parent_orig_indices = Vec::new();
        for (allowed_idx, pf) in child_parent_filters.iter().enumerate() {
            if matches!(pf.discriminant, PushedDown::Yes) {
                all_predicates.push(Arc::clone(&pf.predicate));
                pushed_parent_orig_indices.push(parent_orig_indices[allowed_idx]);
            }
        }
        let num_parent = all_predicates.len() - num_self;

        let child_res = push_down_rec(child, all_predicates, config, phase)?;
        new_children.push(child_res.updated_node.unwrap_or_else(|| Arc::clone(child)));

        let mut returned: Vec<PushedDown> = child_res.filters.into_iter().collect();
        if returned.len() != num_self + num_parent {
            return internal_err!(
                "Filter pushdown returned {} filters instead of {} from {}",
                returned.len(),
                num_self + num_parent,
                child.name()
            );
        }
        let returned_parent = returned.split_off(num_self);

        let mut mapped_self = vec![PushedDown::No; child_self_filters.len()];
        for (pos, res) in self_orig_indices.into_iter().zip(returned) {
            mapped_self[pos] = res;
        }
        let self_results = mapped_self
            .into_iter()
            .zip(child_self_filters)
            .map(|(support, expr)| support.wrap_expression(expr))
            .collect();
        self_filters_supports.push(self_results);

        for slot in &mut parent_filter_supports {
            slot.push(PushedDown::No);
        }
        for (orig_idx, res) in pushed_parent_orig_indices.into_iter().zip(returned_parent) {
            parent_filter_supports[orig_idx][child_idx] = res;
        }
    }

    let updated_node = replace_children_if_necessary(Arc::clone(node), new_children)?;
    let mut res = updated_node.handle_child_pushdown_result(
        phase,
        ChildPushdownResult {
            parent_filters: parent_predicates
                .into_iter()
                .enumerate()
                .map(|(idx, filter)| ChildFilterPushdownResult {
                    filter,
                    child_results: parent_filter_supports[idx].clone(),
                })
                .collect(),
            self_filters: self_filters_supports,
        },
        config,
    )?;
    if res.updated_node.is_none() && !Arc::ptr_eq(&updated_node, node) {
        res.updated_node = Some(updated_node);
    }
    Ok(res)
}
