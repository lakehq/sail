// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema as ArrowSchema;
use datafusion::arrow::compute::CastOptions;
use datafusion_common::{Column as DfColumn, ScalarValue};
use datafusion_expr::{
    BinaryExpr as DfBinaryExpr, Cast as DfCast, Expr as DfExpr, Operator, TryCast as DfTryCast,
};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{
    BinaryExpr, CastExpr, Column, IsNotNullExpr, IsNullExpr, Literal, NegativeExpr, NotExpr,
    TryCastExpr,
};
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::data_type::RelationSchema;
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{
    BinaryOperator, ColumnReference, ExpressionKind, UnaryOperator,
};
use sail_plan_core::graph::id::ExpressionId;

use crate::arrow::{data_type_to_arrow, field_to_arrow, symbol_to_str, typed_value_to_scalar};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::registry::{FunctionKernels, ScalarFunctionKernelContext};

fn map_binary_operator(op: BinaryOperator) -> Operator {
    match op {
        BinaryOperator::Eq => Operator::Eq,
        BinaryOperator::NotEq => Operator::NotEq,
        BinaryOperator::Lt => Operator::Lt,
        BinaryOperator::LtEq => Operator::LtEq,
        BinaryOperator::Gt => Operator::Gt,
        BinaryOperator::GtEq => Operator::GtEq,
        BinaryOperator::And => Operator::And,
        BinaryOperator::Or => Operator::Or,
        BinaryOperator::Add => Operator::Plus,
        BinaryOperator::Sub => Operator::Minus,
        BinaryOperator::Mul => Operator::Multiply,
        BinaryOperator::Div => Operator::Divide,
        BinaryOperator::Mod => Operator::Modulo,
        BinaryOperator::IsDistinctFrom => Operator::IsDistinctFrom,
        BinaryOperator::IsNotDistinctFrom => Operator::IsNotDistinctFrom,
    }
}

/// Builds a DataFusion `PhysicalExpr` from a bound `PlanGraph` expression.
pub fn build_physical_expr(
    graph: &PlanGraph,
    eid: ExpressionId,
    input_schema: &Arc<ArrowSchema>,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let expr = graph
        .expression(eid)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid expression id {}", eid.0)))?;
    match &expr.kind {
        ExpressionKind::Literal(tv) => {
            let scalar = typed_value_to_scalar(graph, *tv)?;
            Ok(Arc::new(Literal::new(scalar)))
        }
        ExpressionKind::Column(col) => match col {
            ColumnReference::Bound { slot, .. } => {
                if slot.input.0 != 0 {
                    return Err(PlanBackendError::Unsupported(format!(
                        "multi-input slot index {} in unary operator",
                        slot.input.0
                    )));
                }
                let pos = slot.position as usize;
                let field = input_schema.fields().get(pos).ok_or_else(|| {
                    PlanBackendError::Admission(format!(
                        "bound column position {pos} out of bounds for schema with {} fields",
                        input_schema.fields().len()
                    ))
                })?;
                Ok(Arc::new(Column::new(field.name(), pos)))
            }
            _ => Err(PlanBackendError::Admission(
                "unbound column reference in physical expression".to_string(),
            )),
        },
        ExpressionKind::Unary { op, expr: child } => {
            let c = build_physical_expr(graph, *child, input_schema, kernels)?;
            match op {
                UnaryOperator::Not => Ok(Arc::new(NotExpr::new(c))),
                UnaryOperator::Negate => Ok(Arc::new(NegativeExpr::new(c))),
                UnaryOperator::IsNull => Ok(Arc::new(IsNullExpr::new(c))),
                UnaryOperator::IsNotNull => Ok(Arc::new(IsNotNullExpr::new(c))),
                UnaryOperator::IsTrue => Ok(Arc::new(BinaryExpr::new(
                    c,
                    Operator::IsNotDistinctFrom,
                    Arc::new(Literal::new(ScalarValue::Boolean(Some(true)))),
                ))),
                UnaryOperator::IsNotTrue => Ok(Arc::new(BinaryExpr::new(
                    c,
                    Operator::IsDistinctFrom,
                    Arc::new(Literal::new(ScalarValue::Boolean(Some(true)))),
                ))),
                UnaryOperator::IsFalse => Ok(Arc::new(BinaryExpr::new(
                    c,
                    Operator::IsNotDistinctFrom,
                    Arc::new(Literal::new(ScalarValue::Boolean(Some(false)))),
                ))),
                UnaryOperator::IsNotFalse => Ok(Arc::new(BinaryExpr::new(
                    c,
                    Operator::IsDistinctFrom,
                    Arc::new(Literal::new(ScalarValue::Boolean(Some(false)))),
                ))),
            }
        }
        ExpressionKind::Binary { op, left, right } => {
            let l = build_physical_expr(graph, *left, input_schema, kernels)?;
            let r = build_physical_expr(graph, *right, input_schema, kernels)?;
            Ok(Arc::new(BinaryExpr::new(l, map_binary_operator(*op), r)))
        }
        ExpressionKind::Cast(cast) => {
            let child = build_physical_expr(graph, cast.expr, input_schema, kernels)?;
            let target_dt = data_type_to_arrow(graph.symbols(), graph.types(), cast.target_type)?;
            if cast.is_try {
                Ok(Arc::new(TryCastExpr::new(child, target_dt)))
            } else {
                let options = CastOptions {
                    safe: !graph.context().semantic.ansi_mode,
                    ..CastOptions::default()
                };
                Ok(Arc::new(CastExpr::new(child, target_dt, Some(options))))
            }
        }
        ExpressionKind::FunctionCall(call) => {
            let Deferred::Ready(fid) = call.function else {
                return Err(PlanBackendError::Admission(
                    "unresolved function call in physical expression".to_string(),
                ));
            };
            let fdef = graph.resources().function(fid).ok_or_else(|| {
                PlanBackendError::Admission(format!("invalid function id {}", fid.0))
            })?;
            let prim_name = symbol_to_str(graph.symbols(), fdef.primitive.name)?;
            let Deferred::Ready(ret_field_core) = &expr.field else {
                return Err(PlanBackendError::Admission(
                    "missing ready field on function call".to_string(),
                ));
            };
            let return_field = Arc::new(field_to_arrow(
                graph.symbols(),
                graph.types(),
                ret_field_core,
            )?);
            let mut arg_exprs = Vec::with_capacity(call.arguments.len());
            let mut arg_fields = Vec::with_capacity(call.arguments.len());
            for arg in &call.arguments {
                arg_exprs.push(build_physical_expr(graph, arg.expr, input_schema, kernels)?);
                let arg_node = graph.expression(arg.expr).ok_or_else(|| {
                    PlanBackendError::Admission(format!("invalid arg expression id {}", arg.expr.0))
                })?;
                let Deferred::Ready(af) = &arg_node.field else {
                    return Err(PlanBackendError::Admission(
                        "missing ready field on function call argument".to_string(),
                    ));
                };
                arg_fields.push(Arc::new(field_to_arrow(
                    graph.symbols(),
                    graph.types(),
                    af,
                )?));
            }
            let ctx = ScalarFunctionKernelContext {
                input_schema: Arc::clone(input_schema),
                arg_exprs,
                arg_fields,
                return_field,
            };
            let kernel =
                kernels.create_scalar_kernel(&prim_name, fdef.primitive.version, fdef, &ctx)?;
            Ok(kernel.expr)
        }
        ExpressionKind::Alias(_) | ExpressionKind::Between(_) => Err(PlanBackendError::Admission(
            "surface syntax expression reached physical execution".to_string(),
        )),
    }
}

/// Builds a DataFusion logical `Expr` referencing `source_schema` for `TableProvider` filter
/// pushdown negotiation (`supports_filters_pushdown`) and `TableProvider::scan`.
///
/// Accepts both `ColumnReference::Bound` (during `TableProvider::scan`) and
/// `ColumnReference::Resolved` (during `PlanScanRead` negotiation when `source_rel_schema` is
/// supplied). Returns `Ok(None)` when the expression uses constructs that cannot be represented
/// as a DataFusion filter expression.
pub fn build_datafusion_filter_expr(
    graph: &PlanGraph,
    eid: ExpressionId,
    source_schema: &ArrowSchema,
    source_rel_schema: Option<&RelationSchema>,
) -> PlanBackendResult<Option<DfExpr>> {
    let expr = graph
        .expression(eid)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid expression id {}", eid.0)))?;
    match &expr.kind {
        ExpressionKind::Literal(tv) => {
            let scalar = typed_value_to_scalar(graph, *tv)?;
            Ok(Some(DfExpr::Literal(scalar, None)))
        }
        ExpressionKind::Column(col) => {
            let pos = match col {
                ColumnReference::Bound { slot, .. } => slot.position as usize,
                ColumnReference::Resolved(attr_id) => {
                    let Some(rel_schema) = source_rel_schema else {
                        return Ok(None);
                    };
                    let Some(p) = rel_schema.position_of(*attr_id) else {
                        return Ok(None);
                    };
                    p as usize
                }
                ColumnReference::Unresolved(_) => return Ok(None),
            };
            let Some(field) = source_schema.fields().get(pos) else {
                return Ok(None);
            };
            Ok(Some(DfExpr::Column(DfColumn::new_unqualified(
                field.name(),
            ))))
        }
        ExpressionKind::Unary { op, expr: child } => {
            let Some(c) =
                build_datafusion_filter_expr(graph, *child, source_schema, source_rel_schema)?
            else {
                return Ok(None);
            };
            let built = match op {
                UnaryOperator::Not => DfExpr::Not(Box::new(c)),
                UnaryOperator::Negate => DfExpr::Negative(Box::new(c)),
                UnaryOperator::IsNull => DfExpr::IsNull(Box::new(c)),
                UnaryOperator::IsNotNull => DfExpr::IsNotNull(Box::new(c)),
                UnaryOperator::IsTrue => DfExpr::IsTrue(Box::new(c)),
                UnaryOperator::IsNotTrue => DfExpr::IsNotTrue(Box::new(c)),
                UnaryOperator::IsFalse => DfExpr::IsFalse(Box::new(c)),
                UnaryOperator::IsNotFalse => DfExpr::IsNotFalse(Box::new(c)),
            };
            Ok(Some(built))
        }
        ExpressionKind::Binary { op, left, right } => {
            let Some(l) =
                build_datafusion_filter_expr(graph, *left, source_schema, source_rel_schema)?
            else {
                return Ok(None);
            };
            let Some(r) =
                build_datafusion_filter_expr(graph, *right, source_schema, source_rel_schema)?
            else {
                return Ok(None);
            };
            Ok(Some(DfExpr::BinaryExpr(DfBinaryExpr::new(
                Box::new(l),
                map_binary_operator(*op),
                Box::new(r),
            ))))
        }
        ExpressionKind::Cast(cast) => {
            let Some(c) =
                build_datafusion_filter_expr(graph, cast.expr, source_schema, source_rel_schema)?
            else {
                return Ok(None);
            };
            let dt = data_type_to_arrow(graph.symbols(), graph.types(), cast.target_type)?;
            if cast.is_try {
                Ok(Some(DfExpr::TryCast(DfTryCast::new(Box::new(c), dt))))
            } else {
                Ok(Some(DfExpr::Cast(DfCast::new(Box::new(c), dt))))
            }
        }
        ExpressionKind::FunctionCall(_) | ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
            Ok(None)
        }
    }
}
