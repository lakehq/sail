// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{Result, plan_datafusion_err};
use datafusion::physical_plan::ExecutionPlan;
use sail_catalog_system::physical_plan::SystemTableExec;
use sail_system_store::catalog::SystemTable;

use super::extension::{
    ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx, PlanPayload, decode_expr, encode_expr,
};
use crate::plan::r#gen as wire;

impl PlanPayload for SystemTableExec {
    super::extension::plan_variant!(SystemTableExec, SystemTable);
    type Payload = wire::SystemTableExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let table =
            serde_json::to_string(&self.table()).map_err(|e| plan_datafusion_err!("{e}"))?;
        let projection = self.projection().map(|x| wire::PhysicalProjection {
            columns: x.iter().map(|c| *c as u64).collect(),
        });
        let filters = self
            .filters()
            .iter()
            .map(|expr| encode_expr(ctx, expr))
            .collect::<Result<_>>()?;
        let fetch = self.fetch().map(|f| f as u64);
        Ok(wire::SystemTableExecNode {
            table,
            projection,
            filters,
            fetch,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::SystemTableExecNode {
            table,
            projection,
            filters,
            fetch,
        } = payload;
        let table: SystemTable =
            serde_json::from_str(&table).map_err(|e| plan_datafusion_err!("{e}"))?;
        let schema = table.schema();
        let projection = projection.map(|x| x.columns.into_iter().map(|c| c as usize).collect());
        let filters = filters
            .iter()
            .map(|expr| decode_expr(ctx, expr, &schema))
            .collect::<Result<Vec<_>>>()?;
        let fetch = fetch.map(|x| x as usize);
        let node = SystemTableExec::try_new(table, projection, filters, fetch)?;
        Ok(Arc::new(node))
    }
}
