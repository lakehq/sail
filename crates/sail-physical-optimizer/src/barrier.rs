// SPDX-License-Identifier: Apache-2.0

use std::fmt::{Debug, Formatter};
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::error::Result;
use datafusion::logical_expr::physical_planning_context::ScalarSubqueryResults;
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::scalar_subquery::{ScalarSubqueryExec, ScalarSubqueryLink};
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, replace_children_if_necessary,
};
use datafusion_physical_expr::Partitioning;
use sail_common_datafusion::session::job::AccessCleanupExec;
use sail_physical_plan::barrier::BarrierExec;
use sail_physical_plan::range_repartition::apply_with_samples;

/// A physical optimizer rule that:
/// 1. Pushes [`ScalarSubqueryExec`] below [`BarrierExec`] whenever at most one child of the
///    barrier references that subquery scope, so scalar subqueries in a barrier's main plan
///    never execute before the barrier's preconditions; and
/// 2. Wraps all precondition children of a [`BarrierExec`] with `RepartitionExec`
///    (round-robin) or `CoalescePartitionsExec` to match the partition count of the actual
///    plan (idempotently).
pub struct EnforceBarrierPartitioning {}

impl EnforceBarrierPartitioning {
    pub fn new() -> Self {
        Self {}
    }
}

impl Default for EnforceBarrierPartitioning {
    fn default() -> Self {
        Self::new()
    }
}

fn references_scalar_scope(
    plan: &Arc<dyn ExecutionPlan>,
    results: &ScalarSubqueryResults,
) -> Result<bool> {
    let mut found = false;
    apply_with_samples(plan, &mut |node| {
        if found {
            return Ok(());
        }
        node.apply_expressions(&mut |expr| {
            let matches = expr.exists(|e| {
                Ok(e.downcast_ref::<ScalarSubqueryExpr>()
                    .is_some_and(|sq| ScalarSubqueryResults::ptr_eq(sq.results(), results)))
            })?;
            if matches {
                found = true;
                Ok(TreeNodeRecursion::Stop)
            } else {
                Ok(TreeNodeRecursion::Continue)
            }
        })?;
        Ok(())
    })?;
    Ok(found)
}

fn push_down_scalar_subqueries(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    if let Some(scalar) = plan.downcast_ref::<ScalarSubqueryExec>() {
        let subqueries = scalar
            .subqueries()
            .iter()
            .map(|link| {
                Ok(ScalarSubqueryLink {
                    plan: push_down_scalar_subqueries(Arc::clone(&link.plan))?,
                    index: link.index,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        return push_scalar_scope_into(
            Arc::clone(scalar.input()),
            subqueries,
            scalar.results().clone(),
        );
    }
    let children = plan
        .children()
        .into_iter()
        .map(|child| push_down_scalar_subqueries(Arc::clone(child)))
        .collect::<Result<Vec<_>>>()?;
    replace_children_if_necessary(plan, children)
}

fn push_scalar_scope_into(
    input: Arc<dyn ExecutionPlan>,
    subqueries: Vec<ScalarSubqueryLink>,
    results: ScalarSubqueryResults,
) -> Result<Arc<dyn ExecutionPlan>> {
    let passthrough_child = if let Some(coop) = input.downcast_ref::<CooperativeExec>() {
        Some(Arc::clone(coop.input()))
    } else {
        input
            .downcast_ref::<AccessCleanupExec>()
            .map(|cleanup| Arc::clone(cleanup.input()))
    };
    if let Some(child) = passthrough_child
        && child.exists(|node| Ok(node.is::<BarrierExec>()))?
    {
        let pushed = push_scalar_scope_into(child, subqueries, results)?;
        return replace_children_if_necessary(input, vec![pushed]);
    }

    if let Some(barrier) = input.downcast_ref::<BarrierExec>() {
        let preconditions_len = barrier.preconditions().len();
        let children: Vec<Arc<dyn ExecutionPlan>> =
            barrier.children().into_iter().cloned().collect();
        let mut referencing = Vec::new();
        for (idx, child) in children.iter().enumerate() {
            if references_scalar_scope(child, &results)? {
                referencing.push(idx);
            }
        }
        // When at most one child references `results` (defaulting to the main plan when
        // all `ScalarSubqueryExpr`s were projected away), push the entire
        // `ScalarSubqueryExec` with its 0..k positional links intact into that child.
        let target_idx = match referencing.as_slice() {
            [] => Some(preconditions_len),
            [only] => Some(*only),
            _ => None,
        };
        if let Some(target_idx) = target_idx {
            let mut scope = Some((subqueries, results));
            let mut new_children = Vec::with_capacity(children.len());
            for (idx, child) in children.into_iter().enumerate() {
                if idx == target_idx
                    && let Some((subqueries, results)) = scope.take()
                {
                    new_children.push(push_scalar_scope_into(child, subqueries, results)?);
                } else {
                    new_children.push(push_down_scalar_subqueries(child)?);
                }
            }
            return replace_children_if_necessary(input, new_children);
        }
    }

    let optimized_input = push_down_scalar_subqueries(input)?;
    Ok(Arc::new(ScalarSubqueryExec::new(
        optimized_input,
        subqueries,
        results,
    )))
}

impl PhysicalOptimizerRule for EnforceBarrierPartitioning {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let plan = if plan.exists(|node| Ok(node.is::<BarrierExec>()))?
            && plan.exists(|node| Ok(node.is::<ScalarSubqueryExec>()))?
        {
            push_down_scalar_subqueries(plan)?
        } else {
            plan
        };

        let result = plan.transform_up(|node: Arc<dyn ExecutionPlan>| {
            let Some(barrier) = node.downcast_ref::<BarrierExec>() else {
                return Ok(Transformed::no(node));
            };

            let plan = barrier.plan();
            let target_partitions = plan.output_partitioning().partition_count();

            let preconditions: Vec<Arc<dyn ExecutionPlan>> = barrier
                .preconditions()
                .iter()
                .map(|precondition| {
                    let precondition_partitions =
                        precondition.output_partitioning().partition_count();
                    // Skip wrapping if both the precondition and the actual plan have only one
                    // partition, since a single precondition partition is sufficient.
                    if precondition_partitions == 1 && target_partitions == 1 {
                        return Ok(precondition.clone());
                    }
                    if target_partitions == 1 {
                        // Coalesce to a single partition.
                        Ok(Arc::new(CoalescePartitionsExec::new(precondition.clone()))
                            as Arc<dyn ExecutionPlan>)
                    } else if precondition.downcast_ref::<RepartitionExec>().is_some_and(
                        |repartition| {
                            !repartition.preserve_order()
                                && matches!(
                                    repartition.partitioning(),
                                    Partitioning::RoundRobinBatch(n) if *n == target_partitions
                                )
                        },
                    ) {
                        Ok(precondition.clone())
                    } else {
                        // Fan out to the target partition count using round-robin.
                        Ok(Arc::new(RepartitionExec::try_new(
                            precondition.clone(),
                            Partitioning::RoundRobinBatch(target_partitions),
                        )?) as Arc<dyn ExecutionPlan>)
                    }
                })
                .collect::<Result<_>>()?;

            let barrier = BarrierExec::new(preconditions, plan.clone());
            Ok(Transformed::yes(Arc::new(barrier) as Arc<dyn ExecutionPlan>))
        })?;
        Ok(result.data)
    }

    fn name(&self) -> &str {
        "EnforceBarrierPartitioning"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

impl Debug for EnforceBarrierPartitioning {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.name())
    }
}
