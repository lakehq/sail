// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, FieldRef, Schema};
use datafusion::common::{Result, plan_datafusion_err};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{Partitioning, PhysicalExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::generated::datafusion_common as gen_datafusion_common;
use datafusion_proto::physical_plan::from_proto::parse_protobuf_partitioning;
use datafusion_proto::physical_plan::{
    PhysicalExtensionCodec, PhysicalPlanDecodeContext, PhysicalPlanNodeExt,
    PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::{
    Partitioning as ProtoPartitioning, PhysicalExprNode, PhysicalPlanNode,
};
use prost::Message;

use crate::proto::converter::RemotePhysicalProtoConverter;

#[cfg(test)]
pub fn decode_remote_physical_plan(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    buf: &[u8],
) -> Result<Arc<dyn ExecutionPlan>> {
    // The remote codec decodes data sources directly into `DataSourceExec`.
    // `RemoteDataSourceExec` is only used before encoding to bypass DataFusion's
    // built-in `DataSourceExec` codec.
    try_decode_physical_plan(ctx, codec, buf)
}

pub fn decode_remote_physical_expr(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    buf: &[u8],
    schema: &Schema,
) -> Result<Arc<dyn PhysicalExpr>> {
    try_decode_physical_expr(ctx, codec, buf, schema)
}

pub fn decode_remote_partitioning(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    buf: &[u8],
    schema: &Schema,
) -> Result<Partitioning> {
    let partitioning = try_decode_message::<ProtoPartitioning>(buf)?;
    let converter = RemotePhysicalProtoConverter::default();
    parse_protobuf_partitioning(
        Some(&partitioning),
        &PhysicalPlanDecodeContext::new(ctx, codec),
        schema,
        &converter,
    )?
    .ok_or_else(|| plan_datafusion_err!("no partitioning found"))
}

pub(super) fn try_decode_message<M>(buf: &[u8]) -> Result<M>
where
    M: Message + Default,
{
    let message =
        M::decode(buf).map_err(|e| plan_datafusion_err!("failed to decode message: {e}"))?;
    Ok(message)
}

pub(super) fn try_decode_schema(buf: &[u8]) -> Result<Schema> {
    let schema = try_decode_message::<gen_datafusion_common::Schema>(buf)?;
    Ok((&schema).try_into()?)
}

pub(super) fn try_decode_field_ref(buf: &[u8]) -> Result<FieldRef> {
    let field = try_decode_message::<gen_datafusion_common::Field>(buf)?;
    let field: Field = (&field).try_into()?;
    Ok(Arc::new(field))
}

#[cfg(test)]
pub(super) fn try_decode_physical_plan(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    buf: &[u8],
) -> Result<Arc<dyn ExecutionPlan>> {
    let plan = try_decode_message::<PhysicalPlanNode>(buf)?;
    proto_to_physical_plan(ctx, codec, &plan)
}

pub(super) fn try_decode_physical_plan_with_converter(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
    buf: &[u8],
) -> Result<Arc<dyn ExecutionPlan>> {
    let plan = try_decode_message::<PhysicalPlanNode>(buf)?;
    proto_to_physical_plan_with_converter(ctx, codec, proto_converter, &plan)
}

pub(crate) fn proto_to_physical_plan(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    plan: &PhysicalPlanNode,
) -> Result<Arc<dyn ExecutionPlan>> {
    let converter = RemotePhysicalProtoConverter::default();
    proto_to_physical_plan_with_converter(ctx, codec, &converter, plan)
}

pub(super) fn proto_to_physical_plan_with_converter(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
    plan: &PhysicalPlanNode,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.try_into_physical_plan_with_converter(ctx, codec, proto_converter)
}

pub(super) fn try_decode_physical_expr(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    buf: &[u8],
    schema: &Schema,
) -> Result<Arc<dyn PhysicalExpr>> {
    let expr = try_decode_message::<PhysicalExprNode>(buf)?;
    proto_to_physical_expr(ctx, codec, &expr, schema)
}

pub(super) fn try_decode_physical_expr_with_converter(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
    buf: &[u8],
    schema: &Schema,
) -> Result<Arc<dyn PhysicalExpr>> {
    let expr = try_decode_message::<PhysicalExprNode>(buf)?;
    proto_to_physical_expr_with_converter(ctx, codec, proto_converter, &expr, schema)
}

pub(super) fn proto_to_physical_expr(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    expr: &PhysicalExprNode,
    schema: &Schema,
) -> Result<Arc<dyn PhysicalExpr>> {
    let converter = RemotePhysicalProtoConverter::default();
    proto_to_physical_expr_with_converter(ctx, codec, &converter, expr, schema)
}

pub(super) fn proto_to_physical_expr_with_converter(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
    expr: &PhysicalExprNode,
    schema: &Schema,
) -> Result<Arc<dyn PhysicalExpr>> {
    proto_converter.proto_to_physical_expr(
        expr,
        schema,
        &PhysicalPlanDecodeContext::new(ctx, codec),
    )
}
