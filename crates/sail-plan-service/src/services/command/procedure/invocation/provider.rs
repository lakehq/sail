// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::{TableProvider, TableType, provider_as_source};
use datafusion::execution::SessionState;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::expressions::Column;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, PhysicalExpr};
use datafusion_common::Result as DataFusionResult;
use datafusion_expr::{Expr, LogicalPlanBuilder};
use sail_common_datafusion::catalog::ManagedLocationReservation;
use sail_common_datafusion::lakeprocedure::{
    LakeProcedureCall, LakeProcedurePlanningTarget, LakeProcedureProvider,
    LakeProcedureRootPlacement,
};
use sail_physical_plan::lake_procedure::LakeProcedureExec;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::finalize::{
    finalize_provider_execution_plan, without_datafusion_optimizers,
};
use sail_plan_backend::registry::PinnedPlanBuilder;

pub(super) struct LakeProcedureBuilder {
    pub(super) provider: Arc<dyn LakeProcedureProvider>,
    pub(super) planning_target: LakeProcedurePlanningTarget,
    pub(super) call: LakeProcedureCall,
    pub(super) reservation: Option<ManagedLocationReservation>,
    pub(super) input_relation_name: Option<String>,
}

#[async_trait]
impl PinnedPlanBuilder for LakeProcedureBuilder {
    async fn build(
        &self,
        mut inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let mut planning_target = self.planning_target.clone();
        if let Some(name) = &self.input_relation_name
            && !inputs.is_empty()
            && let LakeProcedurePlanningTarget::Table { input, .. } = &mut planning_target
        {
            let physical =
                finalize_provider_execution_plan(inputs.remove(0), state.config_options().as_ref())
                    .map_err(|e| PlanBackendError::Analysis(e.to_string()))?;
            let provider = Arc::new(ExecutionPlanTableProvider { plan: physical });
            let logical =
                LogicalPlanBuilder::scan(name.clone(), provider_as_source(provider), None)?
                    .build()?;
            *input = Some(Box::new(logical));
        }
        let no_opt_state = without_datafusion_optimizers(state);
        let plan = self
            .provider
            .plan_physical_procedure(&no_opt_state, planning_target, &self.call)
            .await?;
        let mut implementation =
            finalize_provider_execution_plan(plan.implementation, state.config_options().as_ref())?;
        if plan.root_placement == LakeProcedureRootPlacement::Coordinator
            && implementation.output_partitioning().partition_count() != 1
        {
            implementation = Arc::new(CoalescePartitionsExec::new(implementation));
        }
        let exec =
            LakeProcedureExec::try_new(self.call.clone(), implementation, plan.root_placement)?
                .with_reservation(self.reservation.clone());
        Ok(Arc::new(exec))
    }
}

#[derive(Debug)]
struct ExecutionPlanTableProvider {
    plan: Arc<dyn ExecutionPlan>,
}

#[async_trait]
impl TableProvider for ExecutionPlanTableProvider {
    fn schema(&self) -> SchemaRef {
        self.plan.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if let Some(indices) = projection {
            let schema = self.plan.schema();
            let exprs = indices
                .iter()
                .map(|&idx| {
                    let field = schema.field(idx);
                    (
                        Arc::new(Column::new(field.name(), idx)) as Arc<dyn PhysicalExpr>,
                        field.name().clone(),
                    )
                })
                .collect::<Vec<_>>();
            Ok(Arc::new(ProjectionExec::try_new(
                exprs,
                Arc::clone(&self.plan),
            )?))
        } else {
            Ok(Arc::clone(&self.plan))
        }
    }
}
