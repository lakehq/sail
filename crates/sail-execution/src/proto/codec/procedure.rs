// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::physical_plan::ExecutionPlan;
use sail_common_datafusion::lakeprocedure::LakeProcedureRootPlacement;
use sail_physical_plan::lake_procedure::LakeProcedureExec;

use super::extension::{
    ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx, PlanPayload, decode_plan, encode_plan,
    try_decode_schema, try_encode_schema,
};
use crate::plan::r#gen;

impl PlanPayload for LakeProcedureExec {
    super::extension::plan_variant!(LakeProcedureExec, LakeProcedure);
    type Payload = r#gen::LakeProcedureExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        self.validate()?;
        sail_iceberg::physical_plan::validate_iceberg_procedure_call_identity(
            self.input(),
            self.call(),
        )?;
        let schema = try_encode_schema(self.schema_ref().as_ref())?;
        let call = serde_json::to_string(self.call())
            .map_err(|e| plan_datafusion_err!("failed to encode LakeProcedureCall: {e}"))?;
        let input = encode_plan(ctx, self.input().clone())?;
        let root_placement = match self.root_placement() {
            LakeProcedureRootPlacement::Coordinator => 0,
            LakeProcedureRootPlacement::Distributed => 1,
        };
        Ok(Self::Payload {
            schema,
            call,
            input,
            root_placement,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::LakeProcedureExecNode {
            schema,
            call,
            input,
            root_placement,
        } = payload;
        let schema = Arc::new(try_decode_schema(&schema)?);
        let call: sail_common_datafusion::lakeprocedure::LakeProcedureCall =
            serde_json::from_str(&call)
                .map_err(|e| plan_datafusion_err!("failed to decode LakeProcedureCall: {e}"))?;
        let input = decode_plan(ctx, &input)?;
        let root_placement = match root_placement {
            0 => LakeProcedureRootPlacement::Coordinator,
            1 => LakeProcedureRootPlacement::Distributed,
            value => {
                return plan_err!("invalid lake procedure root placement: {value}");
            }
        };
        sail_iceberg::physical_plan::validate_iceberg_procedure_call_identity(&input, &call)?;
        let mut pending = vec![&input];
        while let Some(node) = pending.pop() {
            if let Some(exec) =
                node.downcast_ref::<sail_delta_lake::physical_plan::DeltaMaintenanceExec>()
                && exec.call() != &call
            {
                return plan_err!("Delta maintenance call does not match its procedure boundary");
            }
            pending.extend(node.children());
        }
        let procedure = LakeProcedureExec::try_new(call, input, root_placement)?;
        if procedure.schema_ref().as_ref() != schema.as_ref() {
            return plan_err!("decoded lake procedure schema does not match its descriptor");
        }
        Ok(Arc::new(procedure))
    }
}
