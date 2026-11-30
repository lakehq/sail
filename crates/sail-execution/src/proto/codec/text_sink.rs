// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{Result, plan_err};
use datafusion::datasource::physical_plan::{FileSink, FileSinkConfig};
use datafusion::datasource::sink::DataSinkExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::protobuf;
use prost::Message;
use sail_data_source::formats::text::writer::{TextSink, TextWriterOptions};

use super::RemoteExecutionCodec;
use super::extension::{
    ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx, PlanPayload, decode_message, decode_plan,
    encode_plan, try_decode_schema, try_encode_schema,
};
use crate::plan::r#gen as wire;

impl PlanPayload for DataSinkExec {
    super::extension::plan_variant!(TextSinkExec, TextSink);
    type Payload = wire::TextSinkExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let Some(sink) = self.sink().downcast_ref::<TextSink>() else {
            return plan_err!("expected TextSink");
        };
        let sort_order =
            self.encode_sort_order(ctx)?
                .map(|sort| wire::PhysicalSortExprNodeCollection {
                    physical_sort_expr_nodes: sort
                        .physical_sort_expr_nodes
                        .iter()
                        .map(Message::encode_to_vec)
                        .collect(),
                });
        let options = sink.writer_options();
        Ok(Self::Payload {
            input: encode_plan(ctx, Arc::clone(self.input()))?,
            base_config: protobuf::FileSinkConfig::try_from(sink.config())?.encode_to_vec(),
            schema: try_encode_schema(self.schema().as_ref())?,
            line_sep: vec![options.line_sep],
            compression_type_variant: RemoteExecutionCodec
                .try_encode_compression_type_variant(options.compression)?,
            sort_order,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [line_sep] = payload.line_sep.as_slice() else {
            return plan_err!(
                "try_decode: line separator must be a single byte, got: {:?}",
                payload.line_sep
            );
        };
        let compression = RemoteExecutionCodec
            .try_decode_compression_type_variant(payload.compression_type_variant)?;
        let options = TextWriterOptions::new(*line_sep, compression);
        let config = FileSinkConfig::try_from(&decode_message::<protobuf::FileSinkConfig>(
            &payload.base_config,
        )?)?;
        let sort_order = payload
            .sort_order
            .map(|sort| -> Result<_> {
                Ok(protobuf::PhysicalSortExprNodeCollection {
                    physical_sort_expr_nodes: sort
                        .physical_sort_expr_nodes
                        .iter()
                        .map(|b| decode_message(b))
                        .collect::<Result<_>>()?,
                })
            })
            .transpose()?;
        let schema = try_decode_schema(&payload.schema)?;
        Ok(Arc::new(DataSinkExec::new(
            decode_plan(ctx, &payload.input)?,
            Arc::new(TextSink::new(config, options)),
            DataSinkExec::decode_sort_order(sort_order.as_ref(), ctx, &schema)?,
        )))
    }
}
