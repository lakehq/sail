// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::physical_expr::expressions;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::prelude::SessionContext;
use datafusion_common::{Result as DataFusionResult, plan_datafusion_err};
use datafusion_expr::Expr;
use educe::Educe;
use sail_plan_backend::registry::PinnedScanProvider;

#[derive(Educe)]
#[educe(Debug)]
pub(crate) struct PinnedScanTableProvider {
    #[educe(Debug(ignore))]
    pub context: SessionContext,
    #[educe(Debug(ignore))]
    pub provider: Arc<dyn PinnedScanProvider>,
}

#[async_trait]
impl TableProvider for PinnedScanTableProvider {
    fn schema(&self) -> SchemaRef {
        self.provider.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let state = self.context.state();
        self.provider
            .scan(&state, projection, filters)
            .await
            .map_err(|e| plan_datafusion_err!("{e}"))
    }
}

#[derive(Debug)]
pub(crate) struct LocalExecTableProvider {
    pub plan: Arc<dyn ExecutionPlan>,
}

#[async_trait]
impl TableProvider for LocalExecTableProvider {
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
                    ProjectionExpr {
                        expr: Arc::new(expressions::Column::new(field.name(), idx)),
                        alias: field.name().clone(),
                    }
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
