// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{FieldRef, Schema};
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::{Partitioning, PhysicalExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::generated::datafusion_common as gen_datafusion_common;
use datafusion_proto::physical_plan::to_proto::serialize_partitioning;
use datafusion_proto::physical_plan::{
    PhysicalExtensionCodec, PhysicalPlanNodeExt, PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::{PhysicalExprNode, PhysicalPlanNode};
use prost::Message;
use sail_physical_plan::data_source::RemoteDataSourceExec;

use crate::proto::converter::RemotePhysicalProtoConverter;

pub fn encode_remote_physical_plan(
    codec: &dyn PhysicalExtensionCodec,
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Vec<u8>> {
    let plan = plan
        .transform(|node| {
            if let Some(data_source) = node.downcast_ref::<DataSourceExec>() {
                // TODO: Add SQL planner support and distributed SQL tests for
                // DataFusion's `file_row_index()`.
                let node =
                    Arc::new(RemoteDataSourceExec::new(data_source)) as Arc<dyn ExecutionPlan>;
                Ok(Transformed::yes(node))
            } else {
                Ok(Transformed::no(node))
            }
        })
        .data()?;
    // TODO(distributed-execution): Route dynamic-filter updates and completion from each producer
    // to every consumer with the same expression ID across stage boundaries, including
    // attempt-scoped recreation on retry and route cleanup on cancellation.
    try_encode_physical_plan(codec, plan)
}

pub fn encode_remote_physical_expr(
    codec: &dyn PhysicalExtensionCodec,
    expr: &Arc<dyn PhysicalExpr>,
) -> Result<Vec<u8>> {
    try_encode_physical_expr(codec, expr)
}

pub fn encode_remote_partitioning(
    codec: &dyn PhysicalExtensionCodec,
    partitioning: &Partitioning,
) -> Result<Vec<u8>> {
    let converter = RemotePhysicalProtoConverter::default();
    let partitioning = serialize_partitioning(partitioning, codec, &converter)?;
    try_encode_message(partitioning)
}

pub(super) fn try_encode_message<M>(message: M) -> Result<Vec<u8>>
where
    M: Message,
{
    Ok(message.encode_to_vec())
}

pub(super) fn try_encode_schema(schema: &Schema) -> Result<Vec<u8>> {
    try_encode_message::<gen_datafusion_common::Schema>(schema.try_into()?)
}

pub(super) fn try_encode_field_ref(field: &FieldRef) -> Result<Vec<u8>> {
    try_encode_message::<gen_datafusion_common::Field>(field.as_ref().try_into()?)
}

pub(super) fn try_encode_physical_plan(
    codec: &dyn PhysicalExtensionCodec,
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Vec<u8>> {
    try_encode_message(physical_plan_to_proto(codec, plan)?)
}

pub(super) fn try_encode_physical_plan_with_converter(
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Vec<u8>> {
    try_encode_message(physical_plan_to_proto_with_converter(
        codec,
        proto_converter,
        plan,
    )?)
}

pub(super) fn physical_plan_to_proto(
    codec: &dyn PhysicalExtensionCodec,
    plan: Arc<dyn ExecutionPlan>,
) -> Result<PhysicalPlanNode> {
    let converter = RemotePhysicalProtoConverter::default();
    physical_plan_to_proto_with_converter(codec, &converter, plan)
}

pub(super) fn physical_plan_to_proto_with_converter(
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
    plan: Arc<dyn ExecutionPlan>,
) -> Result<PhysicalPlanNode> {
    PhysicalPlanNode::try_from_physical_plan_with_converter(plan, codec, proto_converter)
}

pub(super) fn try_encode_physical_expr(
    codec: &dyn PhysicalExtensionCodec,
    expr: &Arc<dyn PhysicalExpr>,
) -> Result<Vec<u8>> {
    try_encode_message(physical_expr_to_proto(codec, expr)?)
}

pub(super) fn try_encode_physical_expr_with_converter(
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
    expr: &Arc<dyn PhysicalExpr>,
) -> Result<Vec<u8>> {
    try_encode_message(physical_expr_to_proto_with_converter(
        codec,
        proto_converter,
        expr,
    )?)
}

pub(super) fn physical_expr_to_proto(
    codec: &dyn PhysicalExtensionCodec,
    expr: &Arc<dyn PhysicalExpr>,
) -> Result<PhysicalExprNode> {
    let converter = RemotePhysicalProtoConverter::default();
    physical_expr_to_proto_with_converter(codec, &converter, expr)
}

pub(super) fn physical_expr_to_proto_with_converter(
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
    expr: &Arc<dyn PhysicalExpr>,
) -> Result<PhysicalExprNode> {
    proto_converter.physical_expr_to_proto(expr, codec)
}
