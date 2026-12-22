// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema as ArrowSchema;
use datafusion::arrow::compute::CastOptions;
use datafusion_common::{Column as DataFusionColumn, ScalarValue};
use datafusion_expr::{
    BinaryExpr as DataFusionBinaryExpr, Cast as DataFusionCast, Expr as DataFusionExpr, Operator,
    TryCast as DataFusionTryCast,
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

use crate::arrow::{data_type_to_arrow, field_to_arrow, resolve_symbol, typed_value_to_scalar};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::registry::{FunctionKernels, ScalarFunctionKernelContext};

fn map_binary_operator(operator: BinaryOperator) -> Operator {
    match operator {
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
pub fn build_physical_expression(
    graph: &PlanGraph,
    expression_id: ExpressionId,
    input_schema: &Arc<ArrowSchema>,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let expression = graph.expression(expression_id).ok_or_else(|| {
        PlanBackendError::Admission(format!("invalid expression id {}", expression_id.0))
    })?;
    match &expression.kind {
        ExpressionKind::Literal(typed_value) => {
            let scalar = typed_value_to_scalar(graph, *typed_value)?;
            Ok(Arc::new(Literal::new(scalar)))
        }
        ExpressionKind::Column(column) => match column {
            ColumnReference::Bound { slot, .. } => {
                if slot.input.0 != 0 {
                    return Err(PlanBackendError::Unsupported(format!(
                        "multi-input slot index {} in unary operator",
                        slot.input.0
                    )));
                }
                let position = slot.position as usize;
                let field = input_schema.fields().get(position).ok_or_else(|| {
                    PlanBackendError::Admission(format!(
                        "bound column position {position} out of bounds for schema with {} fields",
                        input_schema.fields().len()
                    ))
                })?;
                Ok(Arc::new(Column::new(field.name(), position)))
            }
            _ => Err(PlanBackendError::Admission(
                "unbound column reference in physical expression".to_string(),
            )),
        },
        ExpressionKind::Unary { op, expr: child } => {
            let child = build_physical_expression(graph, *child, input_schema, kernels)?;
            match op {
                UnaryOperator::Not => Ok(Arc::new(NotExpr::new(child))),
                UnaryOperator::Negate => Ok(Arc::new(NegativeExpr::new(child))),
                UnaryOperator::IsNull => Ok(Arc::new(IsNullExpr::new(child))),
                UnaryOperator::IsNotNull => Ok(Arc::new(IsNotNullExpr::new(child))),
                UnaryOperator::IsTrue => Ok(Arc::new(BinaryExpr::new(
                    child,
                    Operator::IsNotDistinctFrom,
                    Arc::new(Literal::new(ScalarValue::Boolean(Some(true)))),
                ))),
                UnaryOperator::IsNotTrue => Ok(Arc::new(BinaryExpr::new(
                    child,
                    Operator::IsDistinctFrom,
                    Arc::new(Literal::new(ScalarValue::Boolean(Some(true)))),
                ))),
                UnaryOperator::IsFalse => Ok(Arc::new(BinaryExpr::new(
                    child,
                    Operator::IsNotDistinctFrom,
                    Arc::new(Literal::new(ScalarValue::Boolean(Some(false)))),
                ))),
                UnaryOperator::IsNotFalse => Ok(Arc::new(BinaryExpr::new(
                    child,
                    Operator::IsDistinctFrom,
                    Arc::new(Literal::new(ScalarValue::Boolean(Some(false)))),
                ))),
            }
        }
        ExpressionKind::Binary { op, left, right } => {
            let left = build_physical_expression(graph, *left, input_schema, kernels)?;
            let right = build_physical_expression(graph, *right, input_schema, kernels)?;
            Ok(Arc::new(BinaryExpr::new(
                left,
                map_binary_operator(*op),
                right,
            )))
        }
        ExpressionKind::Cast(cast) => {
            let child = build_physical_expression(graph, cast.expr, input_schema, kernels)?;
            let target_type = data_type_to_arrow(graph.symbols(), graph.types(), cast.target_type)?;
            if cast.is_try {
                Ok(Arc::new(TryCastExpr::new(child, target_type)))
            } else {
                let options = CastOptions {
                    safe: !graph.context().semantic.ansi_mode,
                    ..CastOptions::default()
                };
                Ok(Arc::new(CastExpr::new(child, target_type, Some(options))))
            }
        }
        ExpressionKind::FunctionCall(call) => {
            let Deferred::Ready(function_id) = call.function else {
                return Err(PlanBackendError::Admission(
                    "unresolved function call in physical expression".to_string(),
                ));
            };
            let definition = graph.resources().function(function_id).ok_or_else(|| {
                PlanBackendError::Admission(format!("invalid function id {}", function_id.0))
            })?;
            let primitive_name = resolve_symbol(graph.symbols(), definition.primitive.name)?;
            let Deferred::Ready(return_field) = &expression.field else {
                return Err(PlanBackendError::Admission(
                    "missing ready field on function call".to_string(),
                ));
            };
            let return_field = Arc::new(field_to_arrow(
                graph.symbols(),
                graph.types(),
                return_field,
            )?);
            let mut argument_expressions = Vec::with_capacity(call.arguments.len());
            let mut argument_fields = Vec::with_capacity(call.arguments.len());
            for argument in &call.arguments {
                argument_expressions.push(build_physical_expression(
                    graph,
                    argument.expr,
                    input_schema,
                    kernels,
                )?);
                let argument_node = graph.expression(argument.expr).ok_or_else(|| {
                    PlanBackendError::Admission(format!(
                        "invalid argument expression id {}",
                        argument.expr.0
                    ))
                })?;
                let Deferred::Ready(argument_field) = &argument_node.field else {
                    return Err(PlanBackendError::Admission(
                        "missing ready field on function call argument".to_string(),
                    ));
                };
                argument_fields.push(Arc::new(field_to_arrow(
                    graph.symbols(),
                    graph.types(),
                    argument_field,
                )?));
            }
            let context = ScalarFunctionKernelContext {
                input_schema: Arc::clone(input_schema),
                argument_expressions,
                argument_fields,
                return_field,
            };
            let kernel = kernels.create_scalar_kernel(
                &primitive_name,
                definition.primitive.version,
                definition,
                &context,
            )?;
            Ok(kernel.expression)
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
/// `ColumnReference::Resolved` (during `PlanScanRead` negotiation when `source_relation_schema` is
/// supplied). Returns `Ok(None)` when the expression uses constructs that cannot be represented
/// as a DataFusion filter expression.
pub fn build_datafusion_filter_expression(
    graph: &PlanGraph,
    expression_id: ExpressionId,
    source_schema: &ArrowSchema,
    source_relation_schema: Option<&RelationSchema>,
) -> PlanBackendResult<Option<DataFusionExpr>> {
    let expression = graph.expression(expression_id).ok_or_else(|| {
        PlanBackendError::Admission(format!("invalid expression id {}", expression_id.0))
    })?;
    match &expression.kind {
        ExpressionKind::Literal(typed_value) => {
            let scalar = typed_value_to_scalar(graph, *typed_value)?;
            Ok(Some(DataFusionExpr::Literal(scalar, None)))
        }
        ExpressionKind::Column(column) => {
            let position = match column {
                ColumnReference::Bound { slot, .. } => slot.position as usize,
                ColumnReference::Resolved(attribute_id) => {
                    let Some(relation_schema) = source_relation_schema else {
                        return Ok(None);
                    };
                    let Some(position) = relation_schema.position_of(*attribute_id) else {
                        return Ok(None);
                    };
                    position as usize
                }
                ColumnReference::Unresolved(_) => return Ok(None),
            };
            let Some(field) = source_schema.fields().get(position) else {
                return Ok(None);
            };
            Ok(Some(DataFusionExpr::Column(
                DataFusionColumn::new_unqualified(field.name()),
            )))
        }
        ExpressionKind::Unary { op, expr: child } => {
            let Some(child) = build_datafusion_filter_expression(
                graph,
                *child,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            let built = match op {
                UnaryOperator::Not => DataFusionExpr::Not(Box::new(child)),
                UnaryOperator::Negate => DataFusionExpr::Negative(Box::new(child)),
                UnaryOperator::IsNull => DataFusionExpr::IsNull(Box::new(child)),
                UnaryOperator::IsNotNull => DataFusionExpr::IsNotNull(Box::new(child)),
                UnaryOperator::IsTrue => DataFusionExpr::IsTrue(Box::new(child)),
                UnaryOperator::IsNotTrue => DataFusionExpr::IsNotTrue(Box::new(child)),
                UnaryOperator::IsFalse => DataFusionExpr::IsFalse(Box::new(child)),
                UnaryOperator::IsNotFalse => DataFusionExpr::IsNotFalse(Box::new(child)),
            };
            Ok(Some(built))
        }
        ExpressionKind::Binary { op, left, right } => {
            let Some(left) = build_datafusion_filter_expression(
                graph,
                *left,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            let Some(right) = build_datafusion_filter_expression(
                graph,
                *right,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            Ok(Some(DataFusionExpr::BinaryExpr(DataFusionBinaryExpr::new(
                Box::new(left),
                map_binary_operator(*op),
                Box::new(right),
            ))))
        }
        ExpressionKind::Cast(cast) => {
            let Some(child) = build_datafusion_filter_expression(
                graph,
                cast.expr,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            let target_type = data_type_to_arrow(graph.symbols(), graph.types(), cast.target_type)?;
            if cast.is_try {
                Ok(Some(DataFusionExpr::TryCast(DataFusionTryCast::new(
                    Box::new(child),
                    target_type,
                ))))
            } else {
                Ok(Some(DataFusionExpr::Cast(DataFusionCast::new(
                    Box::new(child),
                    target_type,
                ))))
            }
        }
        ExpressionKind::FunctionCall(_) | ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
            Ok(None)
        }
    }
}
