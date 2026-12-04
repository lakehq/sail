// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::JoinType;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_expr::{Partitioning, PhysicalExpr};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::joins::{HashJoinExec, NestedLoopJoinExec, PartitionMode};
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, replace_children_if_necessary,
};
use datafusion_common::Result;

/// Applies cluster-mode partition and join topology normalizations so that downstream
/// passes such as `PostFilterPushdown` and `JobGraph` see the exact executed exchanges
/// and join partition modes. All transformations are idempotent.
pub fn normalize_cluster_topology(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let plan = ensure_single_input_partition_for_global_limit(plan)?;
    let plan = ensure_partitioned_hash_join_if_build_side_emits_unmatched_rows(plan)?;
    let plan = ensure_single_probe_partition_for_nested_loop_join(plan)?;
    ensure_worker_input_for_driver_commit(plan)
}

pub fn ensure_worker_input_for_driver_commit(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    fn has_exchange(plan: &Arc<dyn ExecutionPlan>) -> bool {
        if let Some(cooperative) = plan.downcast_ref::<CooperativeExec>() {
            return has_exchange(cooperative.input());
        }
        plan.is::<CoalescePartitionsExec>() || plan.is::<SortPreservingMergeExec>()
    }

    Ok(plan
        .transform_up(|plan| {
            let is_driver_commit = matches!(
                plan.name(),
                "IcebergProcedureExec" | "DeltaMaintenanceExec" | "FileWriteCommitExec"
            );
            if !is_driver_commit {
                return Ok(Transformed::no(plan));
            }
            let children = plan.children();
            let [input] = children.as_slice() else {
                return Ok(Transformed::no(plan));
            };
            if has_exchange(input) {
                return Ok(Transformed::no(plan));
            }
            // A single writer partition still belongs on a worker. Insert the exchange after
            // `OutputRequirements` / `KeepPartitionSensitiveInputs` so redundant-coalesce removal
            // cannot erase this boundary.
            let input = Arc::new(CoalescePartitionsExec::new(Arc::clone(input)));
            Ok(Transformed::yes(replace_children_if_necessary(
                plan,
                vec![input],
            )?))
        })?
        .data)
}

pub fn ensure_single_probe_partition_for_nested_loop_join(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let result = plan.transform_up(|plan| {
        let Some(join) = plan.downcast_ref::<NestedLoopJoinExec>() else {
            return Ok(Transformed::no(plan));
        };
        if !matches!(
            join.join_type(),
            JoinType::Left
                | JoinType::LeftAnti
                | JoinType::LeftSemi
                | JoinType::LeftMark
                | JoinType::Full
        ) || join.right().output_partitioning().partition_count() == 1
        {
            return Ok(Transformed::no(plan));
        }

        // Build-side output needs a match bitmap shared by all probe partitions.
        // Workers cannot share that state, so one task must consume the whole probe side.
        let children = vec![
            Arc::clone(join.left()),
            Arc::new(CoalescePartitionsExec::new(Arc::clone(join.right()))),
        ];
        Ok(Transformed::yes(replace_children_if_necessary(
            plan, children,
        )?))
    })?;
    Ok(result.data)
}

pub fn ensure_single_input_partition_for_global_limit(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let result = plan.transform(|node| {
        if let Some(gl) = node.downcast_ref::<GlobalLimitExec>() {
            let skip = gl.skip();
            let fetch = gl.fetch();
            let input = gl.input();
            if fetch.is_none() && skip == 0 {
                Ok(Transformed::no(node))
            } else if input.output_partitioning().partition_count() > 1 {
                let input = Arc::new(CoalescePartitionsExec::new(input.clone()));
                Ok(Transformed::yes(Arc::new(GlobalLimitExec::new(
                    input, skip, fetch,
                ))))
            } else {
                Ok(Transformed::no(node))
            }
        } else {
            Ok(Transformed::no(node))
        }
    });
    result.map(|t| t.data)
}

pub fn ensure_partitioned_hash_join_if_build_side_emits_unmatched_rows(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    fn repartition(
        plan: Arc<dyn ExecutionPlan>,
        exprs: Vec<Arc<dyn PhysicalExpr>>,
        count: usize,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let plan = if let Some(coalesce) = plan.downcast_ref::<CoalescePartitionsExec>()
            && coalesce.fetch().is_none()
        {
            Arc::clone(coalesce.input())
        } else if let Some(repartition) = plan.downcast_ref::<RepartitionExec>() {
            Arc::clone(repartition.input())
        } else {
            plan
        };
        Ok(Arc::new(RepartitionExec::try_new(
            plan,
            Partitioning::Hash(exprs, count),
        )?))
    }

    let result = plan.transform_up(|plan| {
        let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
            return Ok(Transformed::no(plan));
        };

        if join.mode != PartitionMode::CollectLeft {
            return Ok(Transformed::no(plan));
        }

        if join.null_aware {
            let mut changed = false;
            let children = join
                .children()
                .into_iter()
                .map(|input| {
                    if input.output_partitioning().partition_count() > 1 {
                        changed = true;
                        Arc::new(CoalescePartitionsExec::new(Arc::clone(input)))
                            as Arc<dyn ExecutionPlan>
                    } else {
                        Arc::clone(input)
                    }
                })
                .collect();
            if !changed {
                return Ok(Transformed::no(plan));
            }
            return Ok(Transformed::yes(replace_children_if_necessary(
                plan, children,
            )?));
        }

        if !matches!(
            join.join_type,
            JoinType::Left
                | JoinType::LeftAnti
                | JoinType::LeftSemi
                | JoinType::LeftMark
                | JoinType::Full
        ) {
            return Ok(Transformed::no(plan));
        }

        let partition_count = join.right.output_partitioning().partition_count().max(1);

        let (left_exprs, right_exprs): (Vec<_>, Vec<_>) = join
            .on
            .iter()
            .map(|(l, r)| (Arc::clone(l), Arc::clone(r)))
            .unzip();

        let left = repartition(Arc::clone(&join.left), left_exprs, partition_count)?;
        let right = repartition(Arc::clone(&join.right), right_exprs, partition_count)?;
        let join = join
            .builder()
            .with_new_children(vec![left, right])?
            .with_partition_mode(PartitionMode::Partitioned)
            .build_exec()?;
        Ok(Transformed::yes(join))
    })?;

    Ok(result.data)
}
