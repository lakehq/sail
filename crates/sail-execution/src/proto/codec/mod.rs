// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{Result, plan_datafusion_err};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{AggregateUDF, HigherOrderUDF, ScalarUDF, WindowUDF};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr_common::physical_expr::proto_decode::PhysicalExprDecodeCtx;
use datafusion::physical_expr_common::physical_expr::proto_encode::PhysicalExprEncodeCtx;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::physical_plan::{PhysicalExtensionCodec, PhysicalProtoConverterExtension};
use prost::Message;

mod aggregate_udf;
mod delta;
mod expr;
mod extension;
mod higher_order_udf;
mod iceberg;
mod lakehouse;
mod legacy;
mod map_partitions;
mod operators;
mod plan_decode;
mod plan_encode;
mod plan_properties;
mod procedure;
mod python_udf;
mod registry;
mod scalar_udf;
mod scan;
mod schema_evolution;
mod sources;
mod stage;
mod system_table;
mod text_sink;
mod values;
mod window_udf;

#[cfg(test)]
mod tests;

pub(super) use higher_order_udf::{decode_higher_order_udf, encode_higher_order_udf};
pub use registry::register_proto;
pub(crate) use registry::{adapt_expr, adapt_plan};

use crate::proto::decode::try_decode_message;

#[derive(Debug)]
pub struct RemoteExecutionCodec;

impl PhysicalExtensionCodec for RemoteExecutionCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.decode_plan(buf, inputs, ctx, proto_converter)
    }

    fn try_encode(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        self.encode_plan(node, buf, proto_converter)
    }

    fn try_decode_udf(&self, name: &str, buf: &[u8]) -> Result<Arc<ScalarUDF>> {
        self.decode_scalar_udf(name, buf)
    }

    fn try_encode_udf(&self, node: &ScalarUDF, buf: &mut Vec<u8>) -> Result<()> {
        self.encode_scalar_udf(node, buf)
    }

    fn try_encode_higher_order_function(
        &self,
        udf: &HigherOrderUDF,
        buf: &mut Vec<u8>,
    ) -> Result<()> {
        if let Some(payload) = encode_higher_order_udf(udf) {
            payload
                .encode(buf)
                .map_err(|e| plan_datafusion_err!("failed to encode higher-order function: {e}"))?;
        }
        Ok(())
    }

    fn try_decode_higher_order_function(
        &self,
        _name: &str,
        buf: &[u8],
    ) -> Result<Arc<HigherOrderUDF>> {
        decode_higher_order_udf(try_decode_message(buf)?)
    }

    fn try_decode_udaf(&self, name: &str, buf: &[u8]) -> Result<Arc<AggregateUDF>> {
        self.decode_aggregate_udf(name, buf)
    }

    fn try_encode_udaf(&self, node: &AggregateUDF, buf: &mut Vec<u8>) -> Result<()> {
        self.encode_aggregate_udf(node, buf)
    }

    fn try_decode_udwf(&self, name: &str, buf: &[u8]) -> Result<Arc<WindowUDF>> {
        self.decode_window_udf(name, buf)
    }

    fn try_encode_udwf(&self, node: &WindowUDF, buf: &mut Vec<u8>) -> Result<()> {
        self.encode_window_udf(node, buf)
    }

    fn try_decode_expr(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn PhysicalExpr>],
        _ctx: &PhysicalExprDecodeCtx<'_>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        self.decode_expr(buf, inputs)
    }

    fn try_encode_expr(
        &self,
        node: &Arc<dyn PhysicalExpr>,
        buf: &mut Vec<u8>,
        _ctx: &PhysicalExprEncodeCtx<'_>,
    ) -> Result<()> {
        self.encode_expr(node, buf)
    }
}
