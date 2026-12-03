// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::JoinType;
use datafusion::physical_expr::Partitioning;
use datafusion::physical_optimizer::output_requirements::OutputRequirementExec;
use datafusion::physical_plan::async_func::AsyncFuncExec;
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode, PiecewiseMergeJoinExec,
};
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::materialized_cte::MaterializedCteExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::scalar_subquery::ScalarSubqueryExec;
use datafusion::physical_plan::sorts::sort::SortExec as DfSortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec as DfSortPreservingMergeExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::unnest::UnnestExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};

use crate::barrier::BarrierExec;
use crate::coalesce::CoalesceExec;
use crate::identity_generate::IdentityGenerateExec;
use crate::map_partitions::MapPartitionsExec;
use crate::monotonic_id::MonotonicIdExec;
use crate::range_repartition::RangeRepartitionExec;
use crate::repartition::ExplicitRepartitionExec;
use crate::seeded_random::SeededRandomExec;
use crate::shared_cte::{SharedCteExec, SharedCteScanExec};
use crate::sorts::sort::SortExec;
use crate::sorts::sort_preserving_merge::SortPreservingMergeExec;
use crate::spark_partition_id::SparkPartitionIdExec;
use crate::tail::TailExec;

/// Returns whether the output of the operator depends on which partition each row is in
/// and on the order of rows within that partition.
pub fn is_partition_sensitive(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.is::<SeededRandomExec>()
        || plan.is::<MonotonicIdExec>()
        || plan.is::<SparkPartitionIdExec>()
}

/// Returns whether the unary plan computes each output partition from the input
/// partition of the same index, so that each row stays in its partition.
pub fn keeps_rows_in_partitions(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.is::<FilterExec>()
        || plan.is::<ProjectionExec>()
        || plan.is::<CooperativeExec>()
        || plan.is::<BufferExec>()
        || plan.is::<AsyncFuncExec>()
        || plan.is::<UnnestExec>()
        || plan.is::<MapPartitionsExec>()
        || plan.is::<IdentityGenerateExec>()
        || plan.is::<OutputRequirementExec>()
        || plan
            .downcast_ref::<SortExec>()
            .is_some_and(SortExec::preserve_partitioning)
        || plan
            .downcast_ref::<DfSortExec>()
            .is_some_and(DfSortExec::preserve_partitioning)
        || is_partition_sensitive(plan)
}

/// Returns the child index whose partitions are preserved one-to-one by `plan`,
/// if `plan` passes that child's partitions through without reshuffling.
pub fn partition_preserving_child(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        return (*join.partition_mode() == PartitionMode::CollectLeft
            && plan.maintains_input_order().get(1) == Some(&true))
        .then_some(1);
    }
    if plan.is::<CrossJoinExec>() {
        return Some(1);
    }
    if let Some(join) = plan.downcast_ref::<NestedLoopJoinExec>() {
        return (!matches!(
            join.join_type(),
            JoinType::Left
                | JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::LeftMark
                | JoinType::Full
        ))
        .then_some(1);
    }
    if let Some(join) = plan.downcast_ref::<PiecewiseMergeJoinExec>() {
        return matches!(
            join.join_type(),
            JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark
        )
        .then_some(1);
    }
    if plan.is::<ScalarSubqueryExec>() || plan.is::<SharedCteExec>() {
        return Some(0);
    }
    if plan.is::<MaterializedCteExec>() {
        return Some(1);
    }
    if let Some(barrier) = plan.downcast_ref::<BarrierExec>() {
        return Some(barrier.preconditions().len());
    }
    (plan.children().len() == 1 && keeps_rows_in_partitions(plan)).then_some(0)
}

/// Pre-`RewriteExplicitRepartition` check returning whether the partitions of `plan`
/// are explicitly defined by the query (`repartition`, `repartitionByRange`, or `coalesce`).
pub fn has_query_partitions(plan: &Arc<dyn ExecutionPlan>) -> bool {
    has_query_partitions_inner(plan, false)
}

/// Post-`RewriteExplicitRepartition` check used by `SharedCte::with_plan` (also matches
/// `RepartitionExec(Hash)` and `CoalescePartitionsExec(fetch=None)` on the partition spine,
/// since optimizer-inserted `Hash` / `CoalescePartitionsExec(fetch=None)` nodes always sit
/// below non-preserving `AggregateExec` / `Join` / `Window` / `GlobalLimitExec` parents).
pub fn has_post_rewrite_query_partitions(plan: &Arc<dyn ExecutionPlan>) -> bool {
    has_query_partitions_inner(plan, true)
}

fn has_query_partitions_inner(plan: &Arc<dyn ExecutionPlan>, post_rewrite: bool) -> bool {
    let mut plan = plan;
    loop {
        if post_rewrite
            && let Some(rep) = plan.downcast_ref::<RepartitionExec>()
            && matches!(rep.partitioning(), Partitioning::RoundRobinBatch(_))
        {
            plan = rep.input();
            continue;
        }
        if plan.is::<ExplicitRepartitionExec>()
            || plan.is::<RangeRepartitionExec>()
            || plan.is::<CoalesceExec>()
        {
            return true;
        }
        if post_rewrite {
            if let Some(rep) = plan.downcast_ref::<RepartitionExec>()
                && matches!(
                    rep.partitioning(),
                    Partitioning::Hash(_, _) | Partitioning::Range(_)
                )
            {
                return true;
            }
            if let Some(coalesce) = plan.downcast_ref::<CoalescePartitionsExec>()
                && coalesce.fetch().is_none()
            {
                return true;
            }
        }
        if let Some(scan) = plan.downcast_ref::<SharedCteScanExec>() {
            return scan.has_query_partitions();
        }
        if let Some(union) = plan.downcast_ref::<UnionExec>() {
            return !union.inputs().is_empty()
                && union
                    .inputs()
                    .iter()
                    .all(|input| has_query_partitions_inner(input, post_rewrite));
        }
        let children = plan.children();
        match partition_preserving_child(plan).and_then(|i| children.get(i).copied()) {
            Some(child) => plan = child,
            None => return false,
        }
    }
}

/// Returns whether `plan`'s partition-preserving spine (looking through optimizer
/// `RepartitionExec(RoundRobinBatch)` and single-partition `CoalescePartitionsExec` /
/// `GlobalLimitExec`) contains an explicit query layout or a query sort
/// (`SortPreservingMergeExec`, `SortExec`, `TailExec`, or ordered `SharedCteScanExec`)
/// whose output partitions or row order would be scrambled by optimizer `RoundRobinBatch`
/// fan-out.
pub fn has_layout_or_sort_on_spine(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let mut plan = plan;
    loop {
        if let Some(rep) = plan.downcast_ref::<RepartitionExec>()
            && matches!(rep.partitioning(), Partitioning::RoundRobinBatch(_))
        {
            plan = rep.input();
            continue;
        }
        if plan.is::<ExplicitRepartitionExec>()
            || plan.is::<RangeRepartitionExec>()
            || plan.is::<CoalesceExec>()
            || plan.is::<SortPreservingMergeExec>()
            || plan.is::<DfSortPreservingMergeExec>()
            || plan.is::<SortExec>()
            || plan.is::<DfSortExec>()
            || plan.is::<TailExec>()
        {
            return true;
        }
        if let Some(coalesce) = plan.downcast_ref::<CoalescePartitionsExec>()
            && coalesce.input().output_partitioning().partition_count() <= 1
        {
            plan = coalesce.input();
            continue;
        }
        if let Some(limit) = plan.downcast_ref::<GlobalLimitExec>()
            && limit.input().output_partitioning().partition_count() <= 1
        {
            plan = limit.input();
            continue;
        }
        if let Some(scan) = plan.downcast_ref::<SharedCteScanExec>() {
            return scan.has_query_partitions() || scan.has_layout_or_sort();
        }
        if let Some(union) = plan.downcast_ref::<UnionExec>() {
            return !union.inputs().is_empty()
                && union.inputs().iter().all(has_layout_or_sort_on_spine);
        }
        let children = plan.children();
        match partition_preserving_child(plan).and_then(|i| children.get(i).copied()) {
            Some(child) => plan = child,
            None => return false,
        }
    }
}
