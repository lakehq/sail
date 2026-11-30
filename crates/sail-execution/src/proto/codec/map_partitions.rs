// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{Result, plan_err};
use datafusion::physical_plan::ExecutionPlan;
use sail_physical_plan::map_partitions::MapPartitionsExec;

use super::RemoteExecutionCodec;
use super::extension::{
    ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx, PlanPayload, decode_plan, encode_plan,
    try_decode_schema, try_encode_schema,
};
use crate::plan::r#gen;

impl PlanPayload for MapPartitionsExec {
    super::extension::plan_variant!(MapPartitionsExec, MapPartitions);
    type Payload = r#gen::MapPartitionsExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let udf = RemoteExecutionCodec.try_encode_stream_udf(self.udf().as_ref())?;
        let schema = try_encode_schema(self.schema().as_ref())?;
        Ok(Self::Payload {
            input: encode_plan(ctx, self.input().clone())?,
            udf: Some(udf),
            schema,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::MapPartitionsExecNode { input, udf, schema } = payload;
        let Some(udf) = udf else {
            return plan_err!("no UDF found for MapPartitionsExec");
        };
        let schema = try_decode_schema(&schema)?;
        Ok(Arc::new(MapPartitionsExec::new(
            decode_plan(ctx, &input)?,
            RemoteExecutionCodec.try_decode_stream_udf(&udf)?,
            Arc::new(schema),
        )))
    }
}
