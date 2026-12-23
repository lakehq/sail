// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::CastOptions;
use datafusion_common::ScalarValue;
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{
    BinaryExpr, CastExpr, Column, IsNotNullExpr, IsNullExpr, Literal, NegativeExpr, NotExpr,
    TryCastExpr,
};
use sail_plan_core::graph::{
    BinaryOperator, ColumnReference, Deferred, ExpressionId, ExpressionKind, PlanGraph,
    RelationSchema, UnaryOperator,
};

use crate::arrow::{data_type_to_arrow, field_to_arrow, require_symbol, typed_value_to_scalar};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::registry::{FunctionKernels, ScalarFunctionKernelContext};

/// Builds a DataFusion `PhysicalExpr` from a bound `PlanGraph` expression.
pub fn build_physical_expression(
    graph: &PlanGraph,
    id: ExpressionId,
    input_schema: &Arc<arrow_schema::Schema>,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let expression = graph
        .expression(id)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid expression id {}", id.0)))?;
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
        ExpressionKind::Unary {
            operator,
            expression: child,
        } => {
            let child = build_physical_expression(graph, *child, input_schema, kernels)?;
            match operator {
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
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => {
            let left = build_physical_expression(graph, *left, input_schema, kernels)?;
            let right = build_physical_expression(graph, *right, input_schema, kernels)?;
            Ok(Arc::new(BinaryExpr::new(
                left,
                to_datafusion_operator(*operator),
                right,
            )))
        }
        ExpressionKind::Cast(cast) => {
            let child = build_physical_expression(graph, cast.expression, input_schema, kernels)?;
            let target_type =
                data_type_to_arrow(graph.symbols(), graph.data_types(), cast.target_type)?;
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
            let primitive_name = require_symbol(graph.symbols(), definition.primitive.name)?;
            let Deferred::Ready(return_field) = &expression.field else {
                return Err(PlanBackendError::Admission(
                    "missing ready field on function call".to_string(),
                ));
            };
            let return_field = Arc::new(field_to_arrow(
                graph.symbols(),
                graph.data_types(),
                return_field,
            )?);
            let argument_expressions = call
                .arguments
                .iter()
                .map(|argument| {
                    build_physical_expression(graph, argument.expression, input_schema, kernels)
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let argument_fields = call
                .arguments
                .iter()
                .map(|argument| {
                    let argument_node = graph.expression(argument.expression).ok_or_else(|| {
                        PlanBackendError::Admission(format!(
                            "invalid argument expression id {}",
                            argument.expression.0
                        ))
                    })?;
                    let Deferred::Ready(argument_field) = &argument_node.field else {
                        return Err(PlanBackendError::Admission(
                            "missing ready field on function call argument".to_string(),
                        ));
                    };
                    Ok(Arc::new(field_to_arrow(
                        graph.symbols(),
                        graph.data_types(),
                        argument_field,
                    )?))
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let context = ScalarFunctionKernelContext {
                input_schema: Arc::clone(input_schema),
                argument_expressions,
                argument_fields,
                return_field,
            };
            let kernel = kernels.build_scalar_kernel(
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
    id: ExpressionId,
    source_schema: &arrow_schema::Schema,
    source_relation_schema: Option<&RelationSchema>,
) -> PlanBackendResult<Option<datafusion_expr::Expr>> {
    let expression = graph
        .expression(id)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid expression id {}", id.0)))?;
    match &expression.kind {
        ExpressionKind::Literal(typed_value) => {
            let scalar = typed_value_to_scalar(graph, *typed_value)?;
            Ok(Some(datafusion_expr::Expr::Literal(scalar, None)))
        }
        ExpressionKind::Column(column) => {
            let position = match column {
                ColumnReference::Bound { slot, .. } => slot.position as usize,
                ColumnReference::Resolved(attribute_id) => {
                    let Some(relation_schema) = source_relation_schema else {
                        return Ok(None);
                    };
                    let Some(position) = relation_schema.find_position(*attribute_id) else {
                        return Ok(None);
                    };
                    position as usize
                }
                ColumnReference::Unresolved(_) => return Ok(None),
            };
            let Some(field) = source_schema.fields().get(position) else {
                return Ok(None);
            };
            Ok(Some(datafusion_expr::Expr::Column(
                datafusion_common::Column::new_unqualified(field.name()),
            )))
        }
        ExpressionKind::Unary {
            operator,
            expression: child,
        } => {
            let Some(child) = build_datafusion_filter_expression(
                graph,
                *child,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            let built = match operator {
                UnaryOperator::Not => datafusion_expr::Expr::Not(Box::new(child)),
                UnaryOperator::Negate => datafusion_expr::Expr::Negative(Box::new(child)),
                UnaryOperator::IsNull => datafusion_expr::Expr::IsNull(Box::new(child)),
                UnaryOperator::IsNotNull => datafusion_expr::Expr::IsNotNull(Box::new(child)),
                UnaryOperator::IsTrue => datafusion_expr::Expr::IsTrue(Box::new(child)),
                UnaryOperator::IsNotTrue => datafusion_expr::Expr::IsNotTrue(Box::new(child)),
                UnaryOperator::IsFalse => datafusion_expr::Expr::IsFalse(Box::new(child)),
                UnaryOperator::IsNotFalse => datafusion_expr::Expr::IsNotFalse(Box::new(child)),
            };
            Ok(Some(built))
        }
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => {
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
            Ok(Some(datafusion_expr::Expr::BinaryExpr(
                datafusion_expr::BinaryExpr::new(
                    Box::new(left),
                    to_datafusion_operator(*operator),
                    Box::new(right),
                ),
            )))
        }
        ExpressionKind::Cast(cast) => {
            let Some(child) = build_datafusion_filter_expression(
                graph,
                cast.expression,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            let target_type =
                data_type_to_arrow(graph.symbols(), graph.data_types(), cast.target_type)?;
            if cast.is_try {
                Ok(Some(datafusion_expr::Expr::TryCast(
                    datafusion_expr::TryCast::new(Box::new(child), target_type),
                )))
            } else {
                Ok(Some(datafusion_expr::Expr::Cast(
                    datafusion_expr::Cast::new(Box::new(child), target_type),
                )))
            }
        }
        ExpressionKind::FunctionCall(_) | ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
            Ok(None)
        }
    }
}

fn to_datafusion_operator(operator: BinaryOperator) -> Operator {
    match operator {
        BinaryOperator::Equal => Operator::Eq,
        BinaryOperator::NotEqual => Operator::NotEq,
        BinaryOperator::LessThan => Operator::Lt,
        BinaryOperator::LessThanOrEqual => Operator::LtEq,
        BinaryOperator::GreaterThan => Operator::Gt,
        BinaryOperator::GreaterThanOrEqual => Operator::GtEq,
        BinaryOperator::Add => Operator::Plus,
        BinaryOperator::Subtract => Operator::Minus,
        BinaryOperator::Multiply => Operator::Multiply,
        BinaryOperator::Divide => Operator::Divide,
        BinaryOperator::Modulo => Operator::Modulo,
        BinaryOperator::And => Operator::And,
        BinaryOperator::Or => Operator::Or,
        BinaryOperator::IsDistinctFrom => Operator::IsDistinctFrom,
        BinaryOperator::IsNotDistinctFrom => Operator::IsNotDistinctFrom,
    }
}
