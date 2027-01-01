// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::execution::SessionState;
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::{
    Distribution, ExecutionPlan, ExecutionPlanProperties, Partitioning,
};
use datafusion_common::{JoinSide, JoinType, Statistics};
use sail_physical_plan::coalesce::CoalesceExec;

use crate::datafusion::broadcast;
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
    if let Some(coop) = plan.downcast_ref::<CooperativeExec>() {
        let inner = strip_hash_repartition(Arc::clone(coop.input()));
        if !Arc::ptr_eq(&inner, coop.input()) {
            return Arc::new(CooperativeExec::new(inner));
        }
        return plan;
    }
    if let Some(buf) = plan.downcast_ref::<BufferExec>() {
        let inner = strip_hash_repartition(Arc::clone(buf.input()));
        if !Arc::ptr_eq(&inner, buf.input()) {
            return Arc::new(BufferExec::new(inner, buf.capacity()));
        }
        return plan;
    }
    plan
}

fn strip_coalesce_partitions(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    if let Some(coalesce) = plan.downcast_ref::<CoalescePartitionsExec>()
        && coalesce.fetch().is_none()
    {
        return Arc::clone(coalesce.input());
    }
    plan
}

fn swap_join_filter(filter: &JoinFilter) -> JoinFilter {
    let swapped_indices = filter
        .column_indices()
        .iter()
        .map(|ci| datafusion::physical_plan::joins::utils::ColumnIndex {
            index: ci.index,
            side: match ci.side {
                JoinSide::Left => JoinSide::Right,
                JoinSide::Right => JoinSide::Left,
                JoinSide::None => JoinSide::None,
            },
        })
        .collect();
    JoinFilter::new(
        Arc::clone(filter.expression()),
        swapped_indices,
        Arc::clone(filter.schema()),
    )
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

fn swapped_projection(
    join: &HashJoinExec,
    left_len: usize,
    right_len: usize,
) -> Option<Vec<usize>> {
    let outputs_both = matches!(
        *join.join_type(),
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
    );
    match join.projection.as_ref() {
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
    }
}

/// Collects raw plan pointers whose output partitioning is directly relied on by an ancestor
/// requiring `Distribution::HashPartitioned` (looking through passthrough wrappers).
fn collect_hash_partitioned_targets(plan: &Arc<dyn ExecutionPlan>) -> HashSet<usize> {
    fn mark_through_passthrough(node: &Arc<dyn ExecutionPlan>, targets: &mut HashSet<usize>) {
        let mut cur = node;
        loop {
            targets.insert(Arc::as_ptr(cur) as *const () as usize);
            if (cur.is::<ProjectionExec>()
                || cur.is::<FilterExec>()
                || cur.is::<CooperativeExec>()
                || cur.is::<BufferExec>())
                && let Some(child) = cur.children().first()
            {
                cur = child;
                continue;
            }
            break;
        }
    }

    let mut targets = HashSet::new();
    let _ = plan.apply(|node| {
        let reqs = node.input_distribution_requirements().into_per_child();
        let children = node.children();
        for (req, child) in reqs.iter().zip(children.iter()) {
            if matches!(req, Distribution::KeyPartitioned(_)) {
                mark_through_passthrough(child, &mut targets);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    targets
}

fn preserve_output_partitioning(
    rebuilt: Arc<dyn ExecutionPlan>,
    old_partitions: usize,
    old_partitioning: &Partitioning,
    needs_hash: bool,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    if needs_hash && matches!(old_partitioning, Partitioning::Hash(_, _)) {
        if rebuilt.output_partitioning().to_string() != old_partitioning.to_string() {
            return Ok(Arc::new(RepartitionExec::try_new(
                rebuilt,
                old_partitioning.clone(),
            )?));
        }
        return Ok(rebuilt);
    }
    if old_partitions == 1 && rebuilt.output_partitioning().partition_count() > 1 {
        return Ok(Arc::new(CoalescePartitionsExec::new(rebuilt)));
    }
    Ok(rebuilt)
}

pub(crate) fn reselect_hash_join_modes(
    plan: Arc<dyn ExecutionPlan>,
    state: &SessionState,
    enable_join_swap: bool,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let config = state.config_options();
    let opt = &config.optimizer;
    let target_partitions = config.execution.target_partitions.max(1);
    let stats_ctx = state
        .statistics_registry()
        .cloned()
        .map(StatisticsContext::new_with_registry)
        .unwrap_or_default();
    let get_stats =
        |p: &Arc<dyn ExecutionPlan>| stats_ctx.compute(p.as_ref(), &StatisticsArgs::new());
    let hash_targets = collect_hash_partitioned_targets(&plan);

    let transformed = plan.transform_up(|node| {
        let Some(join) = node.downcast_ref::<HashJoinExec>() else {
            return Ok(Transformed::no(node));
        };
        let node_ptr = Arc::as_ptr(&node) as *const () as usize;
        let needs_hash = hash_targets.contains(&node_ptr);
        let old_partitioning = node.output_partitioning().clone();
        let old_partitions = old_partitioning.partition_count();

        if join.mode == PartitionMode::CollectLeft && !join.null_aware {
            let left_raw = strip_coalesce_partitions(Arc::clone(join.left()));
            let right_raw = Arc::clone(join.right());
            let left_stats = get_stats(&left_raw)?;
            let left_fits = broadcast::can_collect(&left_raw, &left_stats, None, opt, get_stats);
            if !left_fits {
                let right_stats = get_stats(&right_raw)?;
                let right_fits =
                    broadcast::can_collect(&right_raw, &right_stats, None, opt, get_stats);
                if enable_join_swap
                    && right_fits
                    && let Some(swapped_type) = swap_df_join_type(*join.join_type())
                {
                    let new_on: Vec<_> = join
                        .on()
                        .iter()
                        .map(|(l, r)| (Arc::clone(r), Arc::clone(l)))
                        .collect();
                    let new_filter = join.filter().map(swap_join_filter);
                    let new_proj = swapped_projection(
                        join,
                        left_raw.schema().fields().len(),
                        right_raw.schema().fields().len(),
                    );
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
                        new_filter,
                        &swapped_type,
                        new_proj,
                        PartitionMode::CollectLeft,
                        join.null_equality(),
                        join.null_aware,
                    )?);
                    if rebuilt.schema() == node.schema() {
                        let rebuilt = preserve_output_partitioning(
                            rebuilt,
                            old_partitions,
                            &old_partitioning,
                            needs_hash,
                        )?;
                        return Ok(Transformed::yes(rebuilt));
                    }
                }

                // Neither side fits broadcast threshold: downgrade CollectLeft to Partitioned
                // (or coalesce probe to 1 partition if repartitioning joins is disabled).
                if opt.repartition_joins && target_partitions > 1 {
                    let join_parts = if old_partitions > 1 {
                        old_partitions
                    } else {
                        target_partitions
                    };
                    let left_keys: Vec<_> = join.on().iter().map(|(l, _)| Arc::clone(l)).collect();
                    let right_keys: Vec<_> = join.on().iter().map(|(_, r)| Arc::clone(r)).collect();
                    let new_left: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
                        left_raw,
                        Partitioning::Hash(left_keys, join_parts),
                    )?);
                    let new_right: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
                        right_raw,
                        Partitioning::Hash(right_keys, join_parts),
                    )?);
                    let rebuilt: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
                        new_left,
                        new_right,
                        join.on().to_vec(),
                        join.filter().cloned(),
                        join.join_type(),
                        join.projection.as_deref().map(|p| p.to_vec()),
                        PartitionMode::Partitioned,
                        join.null_equality(),
                        join.null_aware,
                    )?);
                    if rebuilt.schema() == node.schema() {
                        let rebuilt = preserve_output_partitioning(
                            rebuilt,
                            old_partitions,
                            &old_partitioning,
                            needs_hash,
                        )?;
                        return Ok(Transformed::yes(rebuilt));
                    }
                } else if right_raw.output_partitioning().partition_count() > 1 {
                    let new_right: Arc<dyn ExecutionPlan> =
                        Arc::new(CoalesceExec::new(right_raw, 1));
                    let rebuilt: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
                        Arc::clone(join.left()),
                        new_right,
                        join.on().to_vec(),
                        join.filter().cloned(),
                        join.join_type(),
                        join.projection.as_deref().map(|p| p.to_vec()),
                        PartitionMode::CollectLeft,
                        join.null_equality(),
                        join.null_aware,
                    )?);
                    if rebuilt.schema() == node.schema() {
                        let rebuilt = preserve_output_partitioning(
                            rebuilt,
                            old_partitions,
                            &old_partitioning,
                            needs_hash,
                        )?;
                        return Ok(Transformed::yes(rebuilt));
                    }
                }
            }
            return Ok(Transformed::no(node));
        }

        if join.mode != PartitionMode::Partitioned {
            return Ok(Transformed::no(node));
        }
        let left_raw = strip_hash_repartition(Arc::clone(join.left()));
        let right_raw = strip_hash_repartition(Arc::clone(join.right()));
        let left_stats = get_stats(&left_raw)?;
        let right_stats = get_stats(&right_raw)?;
        let left_fits = broadcast::can_collect(&left_raw, &left_stats, None, opt, get_stats);
        let right_fits = broadcast::can_collect(&right_raw, &right_stats, None, opt, get_stats);
        let force_collect = !opt.repartition_joins || target_partitions <= 1;
        if !force_collect && !left_fits && !right_fits {
            return Ok(Transformed::no(node));
        }

        let want_swap = enable_join_swap
            && (if force_collect {
                right_is_smaller_stats(&left_stats, &right_stats)
            } else {
                right_fits && (!left_fits || right_is_smaller_stats(&left_stats, &right_stats))
            });

        if want_swap && let Some(swapped_type) = swap_df_join_type(*join.join_type()) {
            let new_on: Vec<_> = join
                .on()
                .iter()
                .map(|(l, r)| (Arc::clone(r), Arc::clone(l)))
                .collect();
            let new_filter = join.filter().map(swap_join_filter);
            let new_proj = swapped_projection(
                join,
                left_raw.schema().fields().len(),
                right_raw.schema().fields().len(),
            );
            let new_left: Arc<dyn ExecutionPlan> =
                if right_raw.output_partitioning().partition_count() > 1 {
                    Arc::new(CoalescePartitionsExec::new(Arc::clone(&right_raw)))
                } else {
                    Arc::clone(&right_raw)
                };
            let new_right: Arc<dyn ExecutionPlan> = if force_collect
                && !right_fits
                && left_raw.output_partitioning().partition_count() > 1
            {
                Arc::new(CoalesceExec::new(Arc::clone(&left_raw), 1))
            } else {
                Arc::clone(&left_raw)
            };
            let rebuilt: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
                new_left,
                new_right,
                new_on,
                new_filter,
                &swapped_type,
                new_proj,
                PartitionMode::CollectLeft,
                join.null_equality(),
                join.null_aware,
            )?);
            if rebuilt.schema() == node.schema() {
                let rebuilt = preserve_output_partitioning(
                    rebuilt,
                    old_partitions,
                    &old_partitioning,
                    needs_hash,
                )?;
                return Ok(Transformed::yes(rebuilt));
            }
        }

        if left_fits || force_collect {
            let new_left: Arc<dyn ExecutionPlan> =
                if left_raw.output_partitioning().partition_count() > 1 {
                    Arc::new(CoalescePartitionsExec::new(left_raw))
                } else {
                    left_raw
                };
            let new_right: Arc<dyn ExecutionPlan> = if force_collect
                && !left_fits
                && right_raw.output_partitioning().partition_count() > 1
            {
                Arc::new(CoalesceExec::new(right_raw, 1))
            } else {
                right_raw
            };
            let rebuilt: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
                new_left,
                new_right,
                join.on().to_vec(),
                join.filter().cloned(),
                join.join_type(),
                join.projection.as_deref().map(|p| p.to_vec()),
                PartitionMode::CollectLeft,
                join.null_equality(),
                join.null_aware,
            )?);
            if rebuilt.schema() == node.schema() {
                let rebuilt = preserve_output_partitioning(
                    rebuilt,
                    old_partitions,
                    &old_partitioning,
                    needs_hash,
                )?;
                return Ok(Transformed::yes(rebuilt));
            }
        }

        Ok(Transformed::no(node))
    })?;
    Ok(transformed.data)
}
// SPDX-SnippetEnd
