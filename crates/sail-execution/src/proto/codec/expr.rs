// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{LambdaExpr, LambdaVariable};
use prost::Message;
use sail_common_datafusion::schema_evolution::{
    SchemaEvolutionCastColumnExpr, SchemaEvolutionDefaultExpr,
};
use sail_iceberg::physical_plan::IcebergPartitionTransformExpr;

use super::RemoteExecutionCodec;
use super::extension::ExprPayload;
use crate::plan::r#gen::extended_physical_expr_node::ExprKind;
use crate::plan::r#gen::{ExtendedPhysicalExprNode, LambdaExprNode, LambdaVariableExprNode};
use crate::proto::decode::try_decode_field_ref;
use crate::proto::encode::try_encode_field_ref;

impl RemoteExecutionCodec {
    pub(super) fn decode_expr(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn PhysicalExpr>],
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let node = ExtendedPhysicalExprNode::decode(buf)
            .map_err(|e| plan_datafusion_err!("failed to decode physical expr: {e}"))?;
        let expr_kind = node
            .expr_kind
            .ok_or_else(|| plan_datafusion_err!("missing physical expr node"))?;
        match expr_kind {
            ExprKind::SchemaEvolutionDefault(node) => {
                SchemaEvolutionDefaultExpr::decode_payload(node, inputs)
            }
            ExprKind::SchemaEvolutionCast(node) => {
                SchemaEvolutionCastColumnExpr::decode_payload(node, inputs)
            }
            // Lambdas are handled in converter.rs, but we leave it here for defensive programming.
            ExprKind::Lambda(node) => {
                if inputs.len() != 1 {
                    return plan_err!("LambdaExpr expects exactly one input, got {}", inputs.len());
                }
                Ok(Arc::new(LambdaExpr::try_new(
                    node.params,
                    Arc::clone(&inputs[0]),
                )?))
            }
            ExprKind::LambdaVariable(node) => {
                let field = try_decode_field_ref(&node.field)?;
                let index = usize::try_from(node.index).map_err(|_| {
                    plan_datafusion_err!(
                        "LambdaVariable index {} does not fit in usize",
                        node.index
                    )
                })?;
                Ok(Arc::new(LambdaVariable::new(index, field)))
            }
            ExprKind::IcebergPartitionTransform(node) => {
                IcebergPartitionTransformExpr::decode_payload(node, inputs)
            }
            other => plan_err!("Unsupported physical expr node: {other:?}"),
        }
    }

    pub(super) fn encode_expr(
        &self,
        node: &Arc<dyn PhysicalExpr>,
        buf: &mut Vec<u8>,
    ) -> Result<()> {
        // Lambdas are handled in converter.rs, but we leave it here for defensive programming.
        let expr_kind = if let Some(cast) = node.downcast_ref::<SchemaEvolutionCastColumnExpr>() {
            ExprKind::SchemaEvolutionCast(cast.encode_payload()?)
        } else if let Some(default) = node.downcast_ref::<SchemaEvolutionDefaultExpr>() {
            ExprKind::SchemaEvolutionDefault(default.encode_payload()?)
        } else if let Some(lambda) = node.downcast_ref::<LambdaExpr>() {
            ExprKind::Lambda(LambdaExprNode {
                params: lambda.params().to_vec(),
            })
        } else if let Some(var) = node.downcast_ref::<LambdaVariable>() {
            let index = u32::try_from(var.index()).map_err(|_| {
                plan_datafusion_err!("LambdaVariable index {} does not fit in u32", var.index())
            })?;
            let field = try_encode_field_ref(var.field())?;
            ExprKind::LambdaVariable(LambdaVariableExprNode { index, field })
        } else if let Some(transform) = node.downcast_ref::<IcebergPartitionTransformExpr>() {
            ExprKind::IcebergPartitionTransform(transform.encode_payload()?)
        } else {
            return plan_err!("unsupported physical expr extension: {node}");
        };

        let node = ExtendedPhysicalExprNode {
            expr_kind: Some(expr_kind),
        };
        node.encode(buf)
            .map_err(|e| plan_datafusion_err!("failed to encode physical expr: {e}"))
    }
}
