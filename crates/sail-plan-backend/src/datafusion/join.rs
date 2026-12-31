// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::execution::SessionState;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, Partitioning};
use datafusion_common::{JoinType, Statistics};

use crate::error::PlanBackendResult;

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/join_selection.rs
// SPDX-SnippetAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt
fn strip_hash_repartition(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    if let Some(rep) = plan.downcast_ref::<RepartitionExec>()
        && matches!(rep.partitioning(), Partitioning::Hash(_, _))
    {
        return Arc::clone(rep.input());
    }
    plan
}

fn stats_fit_collect_left(stats: &Statistics, byte_threshold: usize, row_threshold: usize) -> bool {
    match (
        stats.total_byte_size.get_value(),
        stats.num_rows.get_value(),
    ) {
        (Some(&bytes), _) => bytes < byte_threshold,
        (None, Some(&rows)) => rows < row_threshold,
        (None, None) => false,
    }
}

fn right_is_smaller_stats(left: &Statistics, right: &Statistics) -> bool {
    match (
        left.total_byte_size.get_value(),
        right.total_byte_size.get_value(),
    ) {
        (Some(&l), Some(&r)) if l != r => return r < l,
        _ => {}
    }
    match (left.num_rows.get_value(), right.num_rows.get_value()) {
        (Some(&l), Some(&r)) if l != r => return r < l,
        _ => {}
    }
    false
}

fn swap_df_join_type(join_type: JoinType) -> Option<JoinType> {
    match join_type {
        JoinType::Inner => Some(JoinType::Inner),
        JoinType::Left => Some(JoinType::Right),
        JoinType::Right => Some(JoinType::Left),
        JoinType::Full => Some(JoinType::Full),
        JoinType::LeftSemi => Some(JoinType::RightSemi),
        JoinType::RightSemi => Some(JoinType::LeftSemi),
        JoinType::LeftAnti => Some(JoinType::RightAnti),
        JoinType::RightAnti => Some(JoinType::LeftAnti),
        JoinType::LeftMark => Some(JoinType::RightMark),
        JoinType::RightMark => Some(JoinType::LeftMark),
    }
}

pub(crate) fn reselect_hash_join_modes(
    plan: Arc<dyn ExecutionPlan>,
    state: &SessionState,
    enable_join_swap: bool,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let opt = &state.config_options().optimizer;
    let byte_threshold = opt.hash_join_single_partition_threshold;
    let row_threshold = opt.hash_join_single_partition_threshold_rows;
    let stats_ctx = state
        .statistics_registry()
        .cloned()
        .map(StatisticsContext::new_with_registry)
        .unwrap_or_default();

    let transformed = plan.transform_up(|node| {
        let Some(join) = node.downcast_ref::<HashJoinExec>() else {
            return Ok(Transformed::no(node));
        };
        if join.mode != PartitionMode::Partitioned || join.filter().is_some() {
            return Ok(Transformed::no(node));
        }
        let left_raw = strip_hash_repartition(Arc::clone(join.left()));
        let right_raw = strip_hash_repartition(Arc::clone(join.right()));
        let left_stats = stats_ctx.compute(left_raw.as_ref(), &StatisticsArgs::new())?;
        let right_stats = stats_ctx.compute(right_raw.as_ref(), &StatisticsArgs::new())?;
        let left_fits = stats_fit_collect_left(&left_stats, byte_threshold, row_threshold);
        let right_fits = stats_fit_collect_left(&right_stats, byte_threshold, row_threshold);
        if !left_fits && !right_fits {
            return Ok(Transformed::no(node));
        }

        let want_swap = enable_join_swap
            && right_fits
            && (!left_fits || right_is_smaller_stats(&left_stats, &right_stats));

        if want_swap && let Some(swapped_type) = swap_df_join_type(*join.join_type()) {
            let left_len = left_raw.schema().fields().len();
            let right_len = right_raw.schema().fields().len();
            let new_on: Vec<_> = join
                .on()
                .iter()
                .map(|(l, r)| (Arc::clone(r), Arc::clone(l)))
                .collect();
            let outputs_both = matches!(
                *join.join_type(),
                JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
            );
            let new_proj = match join.projection.as_ref() {
                Some(proj) if outputs_both => Some(
                    proj.iter()
                        .map(|&idx| {
                            if idx < left_len {
                                right_len + idx
                            } else {
                                idx - left_len
                            }
                        })
                        .collect(),
                ),
                Some(proj) => Some(proj.to_vec()),
                None if outputs_both => {
                    let mut p = Vec::with_capacity(left_len + right_len);
                    for i in 0..left_len {
                        p.push(right_len + i);
                    }
                    for i in 0..right_len {
                        p.push(i);
                    }
                    Some(p)
                }
                None => None,
            };
            let new_left: Arc<dyn ExecutionPlan> =
                if right_raw.output_partitioning().partition_count() > 1 {
                    Arc::new(CoalescePartitionsExec::new(Arc::clone(&right_raw)))
                } else {
                    Arc::clone(&right_raw)
                };
            let rebuilt: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
                new_left,
                Arc::clone(&left_raw),
                new_on,
                None,
                &swapped_type,
                new_proj,
                PartitionMode::CollectLeft,
                join.null_equality(),
                join.null_aware,
            )?);
            if rebuilt.schema() == node.schema() {
                return Ok(Transformed::yes(rebuilt));
            }
        }

        if left_fits {
            let new_left: Arc<dyn ExecutionPlan> =
                if left_raw.output_partitioning().partition_count() > 1 {
                    Arc::new(CoalescePartitionsExec::new(left_raw))
                } else {
                    left_raw
                };
            let rebuilt: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
                new_left,
                right_raw,
                join.on().to_vec(),
                None,
                join.join_type(),
                join.projection.as_deref().map(|p| p.to_vec()),
                PartitionMode::CollectLeft,
                join.null_equality(),
                join.null_aware,
            )?);
            if rebuilt.schema() == node.schema() {
                return Ok(Transformed::yes(rebuilt));
            }
        }

        Ok(Transformed::no(node))
    })?;
    Ok(transformed.data)
}
// SPDX-SnippetEnd
