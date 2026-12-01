// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::{Distribution, OrderingRequirements, Partitioning};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::output_requirements::OutputRequirementExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::scalar_subquery::ScalarSubqueryExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, replace_children_if_necessary,
};
use sail_physical_plan::repartition::ExplicitRepartitionExec;
use sail_physical_plan::writer_input::{WriterInputExec, WriterInputMode, query_partition_child};

/// Resolves [`WriterInputExec`] nodes after join selection and filter pushdown,
/// and immediately before `EnsureRequirements`.
#[derive(Debug, Default)]
pub struct ResolveWriterInputs;

impl PhysicalOptimizerRule for ResolveWriterInputs {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let Some(writer_input) = plan.downcast_ref::<WriterInputExec>() else {
                return Ok(Transformed::no(plan));
            };
            let is_unresolved_plain = match writer_input.mode() {
                WriterInputMode::Unresolved { partition_keys, .. } => partition_keys.is_empty(),
                _ => false,
            };
            let has_explicit_ordering = writer_input.ordering().is_some();
            let resolved = writer_input.resolve()?;
            if has_explicit_ordering {
                return Ok(Transformed::yes(resolved));
            }
            if let Some(resolved_writer) = resolved.downcast_ref::<WriterInputExec>() {
                let (input, preserved) = preserve_hidden_sort(Arc::clone(resolved_writer.input()))?;
                if !preserved {
                    return Ok(Transformed::yes(resolved));
                }
                let updated: Arc<dyn ExecutionPlan> = match resolved_writer.mode() {
                    WriterInputMode::QueryPartitions => {
                        Arc::new(WriterInputExec::query_partitions(input, None))
                    }
                    WriterInputMode::SinglePartition { .. } => {
                        if stays_single_partition(&input, config.execution.target_partitions) {
                            Arc::new(WriterInputExec::single_partition_ordered(input, None))
                        } else {
                            Arc::new(WriterInputExec::query_partitions(input, None))
                        }
                    }
                    WriterInputMode::Unresolved { .. } => resolved,
                };
                return Ok(Transformed::yes(updated));
            }
            if is_unresolved_plain {
                let (updated, _) = preserve_hidden_sort(resolved)?;
                return Ok(Transformed::yes(updated));
            }
            Ok(Transformed::yes(resolved))
        })
        .data()
    }

    fn name(&self) -> &str {
        "ResolveWriterInputs"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Wraps an upstream [`SortExec`] or [`SortPreservingMergeExec`] in an
/// [`OutputRequirementExec`] when order-preserving operators (such as a computed
/// [`ProjectionExec`](datafusion::physical_plan::projection::ProjectionExec) or a
/// non-merging `coalesce(n)`) hide its sort keys from `output_ordering()`, preventing
/// `EnsureRequirements` from eliminating the sort below `ParquetWriteExec`.
fn preserve_hidden_sort(plan: Arc<dyn ExecutionPlan>) -> Result<(Arc<dyn ExecutionPlan>, bool)> {
    if plan.is::<OutputRequirementExec>() {
        return Ok((plan, true));
    }
    if let Some(sort) = plan.downcast_ref::<SortExec>() {
        let dist = sort
            .input_distribution_requirements()
            .into_per_child()
            .into_iter()
            .next()
            .unwrap_or(Distribution::UnspecifiedDistribution);
        let reqs = OrderingRequirements::from(sort.expr().clone());
        let fetch = sort.fetch();
        return Ok((
            Arc::new(OutputRequirementExec::new(plan, Some(reqs), dist, fetch)),
            true,
        ));
    }
    if let Some(spm) = plan.downcast_ref::<SortPreservingMergeExec>() {
        let reqs = OrderingRequirements::from(spm.expr().clone());
        let fetch = spm.fetch();
        return Ok((
            Arc::new(OutputRequirementExec::new(
                plan,
                Some(reqs),
                Distribution::SinglePartition,
                fetch,
            )),
            true,
        ));
    }
    let idx = if plan.children().len() == 1 || plan.is::<ScalarSubqueryExec>() {
        Some(0)
    } else {
        None
    };
    let Some(idx) = idx else {
        return Ok((plan, false));
    };
    let no_op_coalesce = plan
        .downcast_ref::<ExplicitRepartitionExec>()
        .is_some_and(|rep| {
            matches!(
                plan.output_partitioning(),
                Partitioning::UnknownPartitioning(n)
                    if *n >= rep.input().output_partitioning().partition_count()
            )
        });
    let maintains = no_op_coalesce
        || plan
            .maintains_input_order()
            .get(idx)
            .copied()
            .unwrap_or(false);
    let no_hard_ordering_req = plan
        .required_input_ordering()
        .get(idx)
        .and_then(Option::as_ref)
        .is_none_or(|o| matches!(o, OrderingRequirements::Soft(_)));
    if maintains && no_hard_ordering_req {
        let mut children: Vec<Arc<dyn ExecutionPlan>> =
            plan.children().into_iter().cloned().collect();
        if let Some(target) = children.get_mut(idx) {
            let (new_child, changed) = preserve_hidden_sort(Arc::clone(target))?;
            if changed {
                *target = new_child;
                return Ok((replace_children_if_necessary(plan, children)?, true));
            }
        }
    }
    Ok((plan, false))
}

/// Returns whether `plan` is guaranteed to have at most one output partition
/// after `EnsureRequirements` and `KeepPartitionSensitiveInputs` strip
/// optimizer-added round-robin repartitions.
///
/// When a sort's ordering is hidden from `output_ordering()` by a column-dropping
/// or computed projection, cross-partition merge-sorting is no longer possible,
/// and `CoalescePartitionsExec` across multiple sorted partitions would interleave
/// batches and lose per-file sort order.
fn stays_single_partition(plan: &Arc<dyn ExecutionPlan>, target_partitions: usize) -> bool {
    if plan.output_partitioning().partition_count() > 1 {
        return false;
    }
    if target_partitions <= 1 {
        return true;
    }
    let mut plan = plan;
    loop {
        if plan.output_partitioning().partition_count() > 1 {
            return false;
        }
        if let Some(req) = plan.downcast_ref::<OutputRequirementExec>() {
            if matches!(
                req.input_distribution_requirements()
                    .into_per_child()
                    .first(),
                Some(Distribution::SinglePartition)
            ) {
                return true;
            }
            let Some(child) = req.children().into_iter().next() else {
                return true;
            };
            plan = child;
            continue;
        }
        if plan.is::<SortPreservingMergeExec>() || plan.is::<CoalescePartitionsExec>() {
            return true;
        }
        if let Some(sort) = plan.downcast_ref::<SortExec>()
            && !sort.preserve_partitioning()
        {
            return true;
        }
        if let Some(union) = plan.downcast_ref::<UnionExec>() {
            return union.inputs().len() <= 1
                && union
                    .inputs()
                    .iter()
                    .all(|c| stays_single_partition(c, target_partitions));
        }
        if let Some(idx) = query_partition_child(plan)
            && let Some(child) = plan.children().into_iter().nth(idx)
        {
            plan = child;
            continue;
        }
        if plan.children().is_empty() {
            return true;
        }
        return plan
            .input_distribution_requirements()
            .into_per_child()
            .iter()
            .all(|d| matches!(d, Distribution::SinglePartition))
            && !plan
                .benefits_from_input_partitioning()
                .into_iter()
                .any(|b| b);
    }
}
