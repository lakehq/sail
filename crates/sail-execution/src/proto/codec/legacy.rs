// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::common::Result;
use datafusion::execution::{FunctionRegistry, TaskContext};
use datafusion::logical_expr::physical_planning_context::ScalarSubqueryResults;
use datafusion::logical_expr::{AggregateUDF, ScalarUDF, WindowUDF};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::proto::ExecutionPlanDecode;
use datafusion_proto::physical_plan::{
    PhysicalExtensionCodec, PhysicalPlanDecodeContext, PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::{PhysicalExprNode, PhysicalPlanNode};

/// Adapt an unnamed payload's codec callback to the context used by the typed decoders.
pub(super) struct LegacyPlanDecoder<'a> {
    context: PhysicalPlanDecodeContext<'a>,
    converter: &'a dyn PhysicalProtoConverterExtension,
}

impl<'a> LegacyPlanDecoder<'a> {
    pub(super) fn new(
        task: &'a TaskContext,
        codec: &'a dyn PhysicalExtensionCodec,
        converter: &'a dyn PhysicalProtoConverterExtension,
    ) -> Self {
        Self {
            context: PhysicalPlanDecodeContext::new(task, codec),
            converter,
        }
    }
}

impl ExecutionPlanDecode for LegacyPlanDecoder<'_> {
    fn decode_plan(&self, node: &PhysicalPlanNode) -> Result<Arc<dyn ExecutionPlan>> {
        self.converter.proto_to_execution_plan(node, &self.context)
    }
    fn decode_plan_with_scalar_subquery_results(
        &self,
        node: &PhysicalPlanNode,
        results: ScalarSubqueryResults,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.converter
            .proto_to_execution_plan(node, &self.context.with_scalar_subquery_results(results))
    }
    fn decode_expr(
        &self,
        node: &PhysicalExprNode,
        schema: &Schema,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        self.converter
            .proto_to_physical_expr(node, schema, &self.context)
    }
    fn task_ctx(&self) -> &TaskContext {
        self.context.task_ctx()
    }
    fn decode_udf(&self, name: &str, payload: Option<&[u8]>) -> Result<Arc<ScalarUDF>> {
        match payload {
            Some(buf) => self.context.codec().try_decode_udf(name, buf),
            None => self
                .task_ctx()
                .udf(name)
                .or_else(|_| self.context.codec().try_decode_udf(name, &[])),
        }
    }
    fn decode_udaf(&self, name: &str, payload: Option<&[u8]>) -> Result<Arc<AggregateUDF>> {
        match payload {
            Some(buf) => self.context.codec().try_decode_udaf(name, buf),
            None => self
                .task_ctx()
                .udaf(name)
                .or_else(|_| self.context.codec().try_decode_udaf(name, &[])),
        }
    }
    fn decode_udwf(&self, name: &str, payload: Option<&[u8]>) -> Result<Arc<WindowUDF>> {
        match payload {
            Some(buf) => self.context.codec().try_decode_udwf(name, buf),
            None => self
                .task_ctx()
                .udwf(name)
                .or_else(|_| self.context.codec().try_decode_udwf(name, &[])),
        }
    }
}
