// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PiecewiseMergeJoinExec,
};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{JoinType, Result, Statistics, internal_err};
use datafusion_expr::{LogicalPlan, TableScan, UserDefinedLogicalNode};
use sail_logical_plan::barrier::BarrierNode;
use sail_logical_plan::identity_generate::IdentityGenerateNode;
use sail_logical_plan::map_partitions::MapPartitionsNode;
use sail_logical_plan::monotonic_id::MonotonicIdNode;
use sail_logical_plan::repartition::ExplicitRepartitionNode;
use sail_logical_plan::seeded_random::SeededRandomNode;
use sail_logical_plan::sort::{RequiredSortNode, SortWithinPartitionsNode};
use sail_logical_plan::spark_partition_id::SparkPartitionIdNode;
use sail_physical_plan::partition_layout::{
    has_post_rewrite_query_partitions, partition_preserving_child,
};
use sail_physical_plan::shared_cte::{SharedCte, SharedCteScanExec, share_ctes};
use sail_plan::shared_cte::{CteReference, SharedCteBody};

/// Returns the shared CTE bodies that the plan refers to, each after the bodies that
/// it refers to.
pub(crate) fn shared_cte_bodies(plan: &LogicalPlan) -> Result<Vec<Arc<SharedCteBody>>> {
    fn collect(
        plan: &LogicalPlan,
        seen: &mut HashSet<usize>,
        bodies: &mut Vec<Arc<SharedCteBody>>,
    ) -> Result<()> {
        plan.apply_with_subqueries(|plan| {
            if let LogicalPlan::TableScan(scan) = plan
                && let Some(body) = CteReference::try_from_scan(scan).and_then(|x| x.body())
                && seen.insert(key(body))
            {
                collect(body.plan(), seen, bodies)?;
                bodies.push(Arc::clone(body));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(())
    }
    let mut bodies = vec![];
    collect(plan, &mut HashSet::new(), &mut bodies)?;
    Ok(bodies)
}

fn key(body: &Arc<SharedCteBody>) -> usize {
    Arc::as_ptr(body) as usize
}

#[derive(Clone)]
struct PlannedCte {
    cte: Arc<SharedCte>,
    plan: Arc<dyn ExecutionPlan>,
    statistics: Arc<Statistics>,
}

/// Plans the references to CTE definitions.
///
/// A shared CTE body is planned once, before the plans that refer to it, and each of
/// its references reads its output.
#[derive(Clone, Default)]
pub(crate) struct SharedCtePlanner {
    /// The planned bodies, by the address of the body.
    planned: HashMap<usize, PlannedCte>,
    ctes: Vec<PlannedCte>,
}

impl SharedCtePlanner {
    pub(crate) fn add(
        &mut self,
        body: &Arc<SharedCteBody>,
        name: String,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<()> {
        let statistics = StatisticsContext::new().compute(plan.as_ref(), &StatisticsArgs::new())?;
        let explicit = has_post_rewrite_query_partitions(&plan)
            || has_erased_logical_coalesce(body.plan(), &plan, &self.planned);
        let planned = PlannedCte {
            cte: Arc::new(
                SharedCte::new(self.ctes.len(), name, plan.output_partitioning().clone())
                    .with_plan(Arc::clone(&plan))
                    .with_query_partitions(explicit),
            ),
            plan,
            statistics,
        };
        self.planned.insert(key(body), planned.clone());
        self.ctes.push(planned);
        Ok(())
    }

    pub(crate) fn cte(&self, id: usize) -> Option<&Arc<SharedCte>> {
        self.ctes.get(id).map(|p| &p.cte)
    }

    /// Replaces the plan of the shared CTE with the given identifier by a plan that
    /// returns the rows that its references read, with the same schema.
    pub(crate) fn replace(&mut self, id: usize, plan: Arc<dyn ExecutionPlan>) {
        for planned in self.planned.values_mut().chain(self.ctes.iter_mut()) {
            if planned.cte.id() == id {
                planned.plan = Arc::clone(&plan);
            }
        }
    }

    /// Returns the plan that produces the shared CTEs for their references in the plan.
    pub(crate) fn finish(self, plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let ctes = self.ctes.into_iter().map(|x| (x.cte, x.plan)).collect();
        share_ctes(plan, ctes)
    }
}

/// Detects when a CTE body contained a logical `ExplicitRepartitionNode` (`COALESCE(n)`)
/// on its partition-preserving spine that `RewriteExplicitRepartition` erased as a no-op
/// (`n >= input_partition_count`), without requiring any `ConfigExtension` probe.
fn has_erased_logical_coalesce(
    mut logical: &LogicalPlan,
    mut physical: &Arc<dyn ExecutionPlan>,
    planned: &HashMap<usize, PlannedCte>,
) -> bool {
    loop {
        match logical {
            LogicalPlan::SubqueryAlias(a) => logical = &a.input,
            LogicalPlan::Projection(p) => logical = &p.input,
            LogicalPlan::Filter(f) => logical = &f.input,
            LogicalPlan::Unnest(u) => logical = &u.input,
            LogicalPlan::Extension(ext) => {
                let node = ext.node.as_any();
                if node.is::<ExplicitRepartitionNode>() {
                    return true;
                }
                if node.is::<SeededRandomNode>()
                    || node.is::<MonotonicIdNode>()
                    || node.is::<SparkPartitionIdNode>()
                    || node.is::<IdentityGenerateNode>()
                    || node.is::<SortWithinPartitionsNode>()
                    || node
                        .downcast_ref::<RequiredSortNode>()
                        .is_some_and(RequiredSortNode::preserve_partitioning)
                    || node.is::<MapPartitionsNode>()
                    || node.is::<BarrierNode>()
                {
                    let Some(input) = ext.node.inputs().into_iter().last() else {
                        return false;
                    };
                    logical = input;
                } else {
                    return false;
                }
            }
            LogicalPlan::TableScan(scan) => {
                return CteReference::try_from_scan(scan)
                    .and_then(|r| r.body())
                    .and_then(|b| planned.get(&key(b)))
                    .is_some_and(|p| p.cte.has_query_partitions());
            }
            LogicalPlan::Union(union) => {
                while partition_preserving_child(physical) == Some(0) {
                    let children = physical.children();
                    let [child] = children.as_slice() else {
                        break;
                    };
                    physical = child;
                }
                if let Some(phys_union) = physical.downcast_ref::<UnionExec>()
                    && phys_union.inputs().len() == union.inputs.len()
                {
                    return !union.inputs.is_empty()
                        && union
                            .inputs
                            .iter()
                            .zip(phys_union.inputs())
                            .all(|(l, p)| has_erased_logical_coalesce(l, p, planned));
                }
                return !union.inputs.is_empty()
                    && union
                        .inputs
                        .iter()
                        .all(|l| has_erased_logical_coalesce(l, physical, planned));
            }
            LogicalPlan::Join(join) => {
                let mut swapped_via_proj = false;
                while partition_preserving_child(physical) == Some(0) {
                    let children = physical.children();
                    let [child] = children.as_slice() else {
                        break;
                    };
                    if let Some(proj) = physical.downcast_ref::<ProjectionExec>()
                        && proj.input().is::<CrossJoinExec>()
                        && let Some(first) = proj.expr().first()
                        && let Some(col) = first.expr.downcast_ref::<Column>()
                        && col.index() > 0
                    {
                        swapped_via_proj = true;
                    }
                    physical = child;
                }
                if partition_preserving_child(physical) != Some(1) {
                    return false;
                }
                let children = physical.children();
                let [phys_left, phys_right] = children.as_slice() else {
                    return false;
                };
                let swapped = if let Some(hj) = physical.downcast_ref::<HashJoinExec>() {
                    join_inputs_swapped(
                        join.join_type,
                        *hj.join_type(),
                        hj.projection.as_deref(),
                        hj.left().schema().fields().len(),
                    )
                } else if let Some(nlj) = physical.downcast_ref::<NestedLoopJoinExec>() {
                    join_inputs_swapped(
                        join.join_type,
                        *nlj.join_type(),
                        nlj.projection().as_deref(),
                        nlj.left().schema().fields().len(),
                    )
                } else if let Some(pwmj) = physical.downcast_ref::<PiecewiseMergeJoinExec>() {
                    join_inputs_swapped(
                        join.join_type,
                        pwmj.join_type(),
                        None,
                        phys_left.schema().fields().len(),
                    )
                } else if physical.is::<CrossJoinExec>() {
                    swapped_via_proj
                } else {
                    return false;
                };
                logical = if swapped { &join.left } else { &join.right };
                physical = phys_right;
            }
            _ => return false,
        }
    }
}

fn join_inputs_swapped(
    logical_type: JoinType,
    physical_type: JoinType,
    projection: Option<&[usize]>,
    phys_left_len: usize,
) -> bool {
    match (logical_type, physical_type) {
        (JoinType::Left, JoinType::Right)
        | (JoinType::LeftSemi, JoinType::RightSemi)
        | (JoinType::LeftAnti, JoinType::RightAnti)
        | (JoinType::LeftMark, JoinType::RightMark) => true,
        (JoinType::Inner, JoinType::Inner) => projection
            .and_then(|proj| proj.first())
            .is_some_and(|&idx| idx >= phys_left_len),
        _ => false,
    }
}

#[async_trait]
impl ExtensionPlanner for SharedCtePlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        _node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        _physical_inputs: &[Arc<dyn ExecutionPlan>],
        _session_state: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(None)
    }

    async fn plan_table_scan(
        &self,
        _planner: &dyn PhysicalPlanner,
        scan: &TableScan,
        _session_state: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(reference) = CteReference::try_from_scan(scan) else {
            return Ok(None);
        };
        // The references of a plan that is not optimized by `optimize_shared_ctes` are
        // replaced by their definitions, and the bodies are planned before the references.
        let Some(planned) = reference.body().and_then(|x| self.planned.get(&key(x))) else {
            return internal_err!("CTE reference {} is not planned", scan.table_name);
        };
        let projection = reference
            .body()
            .and_then(|body| body.project(scan.projection.as_deref()));
        Ok(Some(Arc::new(SharedCteScanExec::new(
            Arc::clone(&planned.cte),
            Arc::clone(scan.projected_schema.inner()),
            &planned.statistics,
            projection,
        ))))
    }
}
