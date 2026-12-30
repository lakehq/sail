// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Result, Statistics, internal_err};
use datafusion_expr::{LogicalPlan, TableScan, UserDefinedLogicalNode};
use sail_logical_plan::shared_subplan::{
    SharedSubplanNode, SharedSubplanScanNode, map_subquery_expressions_preserving_names,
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

pub(crate) struct ExtractedSharedSubplan {
    pub(crate) id: usize,
    pub(crate) name: String,
    pub(crate) plan: LogicalPlan,
}

/// Extracts all [`SharedSubplanNode`]s from `plan` (including inside subquery
/// expressions) in dependency order and returns `plan` with each
/// [`SharedSubplanNode`] replaced by its continuation `input`.
pub(crate) fn extract_shared_subplans(
    plan: &LogicalPlan,
) -> Result<(LogicalPlan, Vec<ExtractedSharedSubplan>)> {
    let mut has_any = false;
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Extension(ext) = node
            && ext.node.as_any().is::<SharedSubplanNode>()
        {
            has_any = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if !has_any {
        return Ok((plan.clone(), Vec::new()));
    }

    fn extract(
        plan: LogicalPlan,
        seen: &mut HashSet<usize>,
        out: &mut Vec<ExtractedSharedSubplan>,
    ) -> Result<Transformed<LogicalPlan>> {
        if let LogicalPlan::Extension(ref ext) = plan
            && let Some(shared) = ext.node.as_any().downcast_ref::<SharedSubplanNode>()
        {
            let subplan = extract(shared.subplan().as_ref().clone(), seen, out)?.data;
            if seen.insert(shared.id()) {
                out.push(ExtractedSharedSubplan {
                    id: shared.id(),
                    name: shared.subplan_name().to_string(),
                    plan: subplan,
                });
            }
            let input = extract(shared.input().as_ref().clone(), seen, out)?.data;
            return Ok(Transformed::yes(input));
        }

        map_subquery_expressions_preserving_names(plan, |sub_plan| extract(sub_plan, seen, out))?
            .transform_data(|p| p.map_children(|child| extract(child, seen, out)))
    }

    let mut out = Vec::new();
    let stripped = extract(plan.clone(), &mut HashSet::new(), &mut out)?.data;
    Ok((stripped, out))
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

/// Plans the references to CTE definitions and shared optimizer subplans.
///
/// Each shared body is planned once, before the plans that refer to it, and each of
/// its references reads its output.
#[derive(Clone, Default)]
pub(crate) struct SharedCtePlanner {
    /// The planned SQL CTE bodies, by the address of the body.
    planned: HashMap<usize, PlannedCte>,
    /// The planned shared optimizer subplans, by [`SharedSubplanNode::id`].
    subplans: HashMap<usize, PlannedCte>,
    ctes: Vec<PlannedCte>,
}

impl SharedCtePlanner {
    fn build_planned_cte(
        &self,
        name: String,
        plan: Arc<dyn ExecutionPlan>,
        has_query_partitions: bool,
    ) -> Result<(usize, PlannedCte)> {
        let id = self.ctes.len();
        let statistics = StatisticsContext::new_with_registry(
            sail_physical_optimizer::sail_statistics_registry(),
        )
        .compute(plan.as_ref(), &StatisticsArgs::new())?;
        let planned = PlannedCte {
            cte: Arc::new(
                SharedCte::new(id, name, plan.output_partitioning().clone())
                    .with_plan(Arc::clone(&plan))
                    .with_query_partitions(has_query_partitions),
            ),
            plan,
            statistics,
        };
        Ok((id, planned))
    }

    pub(crate) fn add(
        &mut self,
        body: &Arc<SharedCteBody>,
        name: String,
        plan: Arc<dyn ExecutionPlan>,
        has_query_partitions: bool,
    ) -> Result<usize> {
        let (id, planned) = self.build_planned_cte(name, plan, has_query_partitions)?;
        self.planned.insert(key(body), planned.clone());
        self.ctes.push(planned);
        Ok(id)
    }

    pub(crate) fn has_subplan(&self, subplan_id: usize) -> bool {
        self.subplans.contains_key(&subplan_id)
    }

    pub(crate) fn add_subplan(
        &mut self,
        subplan_id: usize,
        name: String,
        plan: Arc<dyn ExecutionPlan>,
        has_query_partitions: bool,
    ) -> Result<usize> {
        let (id, planned) = self.build_planned_cte(name, plan, has_query_partitions)?;
        self.subplans.insert(subplan_id, planned.clone());
        self.ctes.push(planned);
        Ok(id)
    }

    /// Replaces the plan of the shared CTE with the given identifier by a plan that
    /// returns the rows that its references read, with the same schema.
    pub(crate) fn replace(&mut self, id: usize, plan: Arc<dyn ExecutionPlan>) {
        for planned in self
            .planned
            .values_mut()
            .chain(self.subplans.values_mut())
            .chain(self.ctes.iter_mut())
        {
            if planned.cte.id() == id {
                planned.plan = Arc::clone(&plan);
            }
        }
    }

    pub(crate) fn plans(&self) -> impl Iterator<Item = &Arc<dyn ExecutionPlan>> {
        self.ctes.iter().map(|x| &x.plan)
    }

    /// Returns the plan that produces the shared CTEs for their references in the plan.
    pub(crate) fn finish(self, plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let ctes = self.ctes.into_iter().map(|x| (x.cte, x.plan)).collect();
        share_ctes(plan, ctes)
    }
}

#[async_trait]
impl ExtensionPlanner for SharedCtePlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        _physical_inputs: &[Arc<dyn ExecutionPlan>],
        _session_state: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(scan) = node.as_any().downcast_ref::<SharedSubplanScanNode>() else {
            return Ok(None);
        };
        let Some(planned) = self.subplans.get(&scan.id()) else {
            return internal_err!("shared subplan {} is not planned", scan.subplan_name());
        };
        Ok(Some(Arc::new(SharedCteScanExec::new(
            Arc::clone(&planned.cte),
            planned.plan.schema(),
            &planned.statistics,
            None,
        ))))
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
