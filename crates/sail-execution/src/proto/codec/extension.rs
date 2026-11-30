// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::hash::Hash;
use std::marker::PhantomData;
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{FieldRef, Schema};
use datafusion::common::{
    Result, internal_datafusion_err, internal_err, plan_datafusion_err, plan_err,
};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::PhysicalExpr;
pub(super) use datafusion::physical_plan::proto::{ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx};
use datafusion::physical_plan::proto::{
    ExtensionExprFromProto, ExtensionPlanFromProto, PhysicalExprDecodeCtx, PhysicalExprEncodeCtx,
    extension_expr_node,
};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_proto::protobuf::physical_expr_node::ExprType;
use datafusion_proto::protobuf::physical_plan_node::PhysicalPlanType;
use datafusion_proto::protobuf::{PhysicalExprNode, PhysicalPlanNode};
use prost::Message;
use wire::extended_physical_expr_node::ExprKind;
use wire::extended_physical_plan_node::NodeKind;

pub(super) use crate::plan::r#gen as wire;
pub(super) use crate::proto::decode::{
    try_decode_field_ref, try_decode_message as decode_message, try_decode_schema,
};
pub(super) use crate::proto::encode::{try_encode_field_ref, try_encode_schema};

// The wire types stay in sail-execution. Local transport adapters can therefore implement
// the DataFusion extension traits for operators and expressions owned by other crates.
pub(super) trait PlanPayload: ExecutionPlan {
    type Payload;
    const NAME: &'static str;
    fn pack(payload: Self::Payload) -> NodeKind;
    fn unpack(kind: NodeKind) -> Result<Self::Payload>;
    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload>;
    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>>;
}

macro_rules! plan_variant {
    ($name:ident, $variant:ident) => {
        const NAME: &'static str = concat!("sail.", stringify!($name));
        fn pack(
            payload: Self::Payload,
        ) -> $crate::plan::r#gen::extended_physical_plan_node::NodeKind {
            $crate::plan::r#gen::extended_physical_plan_node::NodeKind::$variant(payload)
        }
        fn unpack(
            kind: $crate::plan::r#gen::extended_physical_plan_node::NodeKind,
        ) -> datafusion::common::Result<Self::Payload> {
            if let $crate::plan::r#gen::extended_physical_plan_node::NodeKind::$variant(payload) =
                kind
            {
                Ok(payload)
            } else {
                datafusion::common::plan_err!(
                    "wrong payload for {}",
                    <Self as $crate::proto::codec::extension::PlanPayload>::NAME
                )
            }
        }
    };
}
pub(super) use plan_variant;

#[derive(Debug)]
pub(super) struct NamedPlan<T> {
    plan: Arc<dyn ExecutionPlan>,
    payload_type: PhantomData<fn() -> T>,
}
impl<T: PlanPayload> NamedPlan<T> {
    pub(super) fn adapt(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        Arc::new(Self {
            plan: Arc::clone(plan),
            payload_type: PhantomData,
        })
    }
}
impl<T: PlanPayload> DisplayAs for NamedPlan<T> {
    fn fmt_as(&self, format: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.plan.fmt_as(format, f)
    }
}
impl<T: PlanPayload> ExecutionPlan for NamedPlan<T> {
    fn name(&self) -> &str {
        T::NAME
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.plan.properties()
    }
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(
            &Arc<dyn PhysicalExpr>,
        ) -> Result<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> Result<datafusion::common::tree_node::TreeNodeRecursion> {
        self.plan.apply_expressions(f)
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return internal_err!("{} carries children in its payload", T::NAME);
        }
        Ok(self)
    }
    fn execute(
        &self,
        _partition: usize,
        _ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        internal_err!("cannot execute wire adapter {}", T::NAME)
    }
    fn try_to_proto(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Option<PhysicalPlanNode>> {
        let plan = self
            .plan
            .downcast_ref::<T>()
            .ok_or_else(|| internal_datafusion_err!("expected {}", T::NAME))?;
        let payload = wire::ExtendedPhysicalPlanNode {
            node_kind: Some(T::pack(plan.encode_payload(ctx)?)),
        }
        .encode_to_vec();
        Ok(Some(ctx.extension_node::<Self>(payload, vec![])?))
    }
}

impl<T: PlanPayload> ExtensionPlanFromProto for NamedPlan<T> {
    const NAME: &'static str = T::NAME;
    fn try_from_proto(
        node: &PhysicalPlanNode,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(PhysicalPlanType::Extension(ext)) = &node.physical_plan_type else {
            return plan_err!("expected extension {}", T::NAME);
        };
        if !ext.inputs.is_empty() {
            return plan_err!("{} already carries its inputs in its payload", T::NAME);
        }
        let kind = decode_message::<wire::ExtendedPhysicalPlanNode>(&ext.node)?
            .node_kind
            .ok_or_else(|| plan_datafusion_err!("missing payload for {}", T::NAME))?;
        T::decode_payload(T::unpack(kind)?, ctx)
    }
}

pub(super) trait ExprPayload: PhysicalExpr + Eq + Hash + Clone {
    type Payload;
    const NAME: &'static str;
    fn pack(payload: Self::Payload) -> ExprKind;
    fn unpack(kind: ExprKind) -> Result<Self::Payload>;
    fn encode_payload(&self) -> Result<Self::Payload>;
    fn decode_payload(
        payload: Self::Payload,
        inputs: &[Arc<dyn PhysicalExpr>],
    ) -> Result<Arc<dyn PhysicalExpr>>;
}
macro_rules! expr_variant {
    ($name:ident, $variant:ident) => {
        const NAME: &'static str = concat!("sail.", stringify!($name));
        fn pack(
            payload: Self::Payload,
        ) -> $crate::plan::r#gen::extended_physical_expr_node::ExprKind {
            $crate::plan::r#gen::extended_physical_expr_node::ExprKind::$variant(payload)
        }
        fn unpack(
            kind: $crate::plan::r#gen::extended_physical_expr_node::ExprKind,
        ) -> datafusion::common::Result<Self::Payload> {
            if let $crate::plan::r#gen::extended_physical_expr_node::ExprKind::$variant(payload) =
                kind
            {
                Ok(payload)
            } else {
                datafusion::common::plan_err!("wrong payload for {}", Self::NAME)
            }
        }
    };
}
pub(super) use expr_variant;

#[derive(Debug, Eq, PartialEq, Hash)]
pub(super) struct NamedExpr<T>(pub(super) T);

impl<T: ExprPayload> fmt::Display for NamedExpr<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}
impl<T: ExprPayload> PhysicalExpr for NamedExpr<T> {
    fn return_field(&self, schema: &Schema) -> Result<FieldRef> {
        self.0.return_field(schema)
    }
    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        self.0.evaluate(batch)
    }
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.0.children()
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Arc::new(self.0.clone()).with_new_children(children)
    }
    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt_sql(f)
    }
    fn expression_id(&self) -> Option<u64> {
        self.0.expression_id()
    }
    fn try_to_proto(&self, ctx: &PhysicalExprEncodeCtx<'_>) -> Result<Option<PhysicalExprNode>> {
        let payload = wire::ExtendedPhysicalExprNode {
            expr_kind: Some(T::pack(self.0.encode_payload()?)),
        }
        .encode_to_vec();
        Ok(Some(extension_expr_node::<Self>(
            ctx,
            payload,
            self.0.children(),
        )?))
    }
}
impl<T: ExprPayload> ExtensionExprFromProto for NamedExpr<T> {
    const NAME: &'static str = T::NAME;
    fn try_from_proto(
        node: &PhysicalExprNode,
        ctx: &PhysicalExprDecodeCtx<'_>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let Some(ExprType::Extension(ext)) = &node.expr_type else {
            return plan_err!("expected extension {}", T::NAME);
        };
        let kind = decode_message::<wire::ExtendedPhysicalExprNode>(&ext.expr)?
            .expr_kind
            .ok_or_else(|| plan_datafusion_err!("missing payload for {}", T::NAME))?;
        T::decode_payload(
            T::unpack(kind)?,
            &ctx.decode_children_expressions(&ext.inputs)?,
        )
    }
}

pub(super) fn encode_plan(
    ctx: &ExecutionPlanEncodeCtx<'_>,
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Vec<u8>> {
    Ok(ctx.encode_child(&plan)?.encode_to_vec())
}
pub(super) fn decode_plan(
    ctx: &ExecutionPlanDecodeCtx<'_>,
    buf: &[u8],
) -> Result<Arc<dyn ExecutionPlan>> {
    ctx.decode_child(&decode_message(buf)?)
}
pub(super) fn encode_expr(
    ctx: &ExecutionPlanEncodeCtx<'_>,
    expr: &Arc<dyn PhysicalExpr>,
) -> Result<Vec<u8>> {
    Ok(ctx.encode_expr(expr)?.encode_to_vec())
}
pub(super) fn decode_expr(
    ctx: &ExecutionPlanDecodeCtx<'_>,
    buf: &[u8],
    schema: &Schema,
) -> Result<Arc<dyn PhysicalExpr>> {
    ctx.decode_expr(&decode_message(buf)?, schema)
}

pub(super) fn try_encode_projection(projection: &[usize]) -> Result<Vec<u64>> {
    projection
        .iter()
        .map(|&x| {
            u64::try_from(x)
                .map_err(|_| plan_datafusion_err!("failed to encode projection index: {x}"))
        })
        .collect()
}

pub(super) fn try_decode_projection(projection: &[u64]) -> Result<Vec<usize>> {
    projection
        .iter()
        .map(|&x| {
            usize::try_from(x)
                .map_err(|_| plan_datafusion_err!("failed to decode projection index: {x}"))
        })
        .collect()
}
