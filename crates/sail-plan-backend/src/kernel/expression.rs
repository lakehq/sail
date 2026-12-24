// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::CastOptions;
use datafusion_common::ScalarValue;
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{
    BinaryExpr, CaseExpr, CastExpr, Column, IsNotNullExpr, IsNullExpr, LikeExpr, Literal,
    NegativeExpr, NotExpr, TryCastExpr, in_list,
};
use sail_plan_core::graph::{
    BinaryOperator, ColumnReference, Deferred, ExpressionId, ExpressionKind, PlanGraph,
    RelationSchema, UnaryOperator,
};

use crate::arrow::{data_type_to_arrow, field_to_arrow, require_symbol, typed_value_to_scalar};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::registry::{FunctionKernels, ScalarFunctionKernelContext};

/// Optional column remapping for multi-input expressions (such as `JoinFilter`).
pub struct MultiInputColumnMap<'a> {
    pub schema: &'a Arc<arrow_schema::Schema>,
    pub left_count: usize,
}

/// Builds a DataFusion `PhysicalExpr` from a bound `PlanGraph` expression.
pub fn build_physical_expression(
    graph: &PlanGraph,
    id: ExpressionId,
    input_schema: &Arc<arrow_schema::Schema>,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    build_physical_expression_with_map(graph, id, input_schema, None, kernels)
}

/// Builds a DataFusion `PhysicalExpr` supporting both unary (`InputIndex(0)`) and binary join
/// (`InputIndex(0)` = left, `InputIndex(1)` = right) column references.
pub fn build_physical_expression_with_map(
    graph: &PlanGraph,
    id: ExpressionId,
    input_schema: &Arc<arrow_schema::Schema>,
    multi_input: Option<&MultiInputColumnMap<'_>>,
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
                let (schema, position) = match multi_input {
                    Some(map) => {
                        let pos = if slot.input.0 == 0 {
                            slot.position as usize
                        } else if slot.input.0 == 1 {
                            map.left_count + slot.position as usize
                        } else {
                            return Err(PlanBackendError::Unsupported(format!(
                                "invalid multi-input slot index {}",
                                slot.input.0
                            )));
                        };
                        (map.schema, pos)
                    }
                    None => {
                        if slot.input.0 != 0 {
                            return Err(PlanBackendError::Unsupported(format!(
                                "multi-input slot index {} in unary operator",
                                slot.input.0
                            )));
                        }
                        (input_schema, slot.position as usize)
                    }
                };
                let field = schema.fields().get(position).ok_or_else(|| {
                    PlanBackendError::Admission(format!(
                        "bound column position {position} out of bounds for schema with {} fields",
                        schema.fields().len()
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
            let child = build_physical_expression_with_map(
                graph,
                *child,
                input_schema,
                multi_input,
                kernels,
            )?;
            match operator {
                UnaryOperator::Not => Ok(Arc::new(NotExpr::new(child))),
                UnaryOperator::Negate => Ok(Arc::new(NegativeExpr::new(child))),
                UnaryOperator::BitwiseNot => {
                    let df_schema = input_schema.as_ref();
                    let child_type = child.data_type(df_schema)?;
                    let neg_one = match child_type {
                        arrow_schema::DataType::Int8 => ScalarValue::Int8(Some(-1)),
                        arrow_schema::DataType::Int16 => ScalarValue::Int16(Some(-1)),
                        arrow_schema::DataType::Int32 => ScalarValue::Int32(Some(-1)),
                        arrow_schema::DataType::Int64 => ScalarValue::Int64(Some(-1)),
                        _ => ScalarValue::Int64(Some(-1)),
                    };
                    Ok(Arc::new(BinaryExpr::new(
                        child,
                        Operator::BitwiseXor,
                        Arc::new(Literal::new(neg_one)),
                    )))
                }
                UnaryOperator::IsNull | UnaryOperator::IsUnknown => {
                    Ok(Arc::new(IsNullExpr::new(child)))
                }
                UnaryOperator::IsNotNull | UnaryOperator::IsNotUnknown => {
                    Ok(Arc::new(IsNotNullExpr::new(child)))
                }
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
            let left = build_physical_expression_with_map(
                graph,
                *left,
                input_schema,
                multi_input,
                kernels,
            )?;
            let right = build_physical_expression_with_map(
                graph,
                *right,
                input_schema,
                multi_input,
                kernels,
            )?;
            let schema = multi_input.map(|m| m.schema).unwrap_or(input_schema);
            if matches!(operator, BinaryOperator::Add | BinaryOperator::Subtract) {
                let left_dt = left.data_type(schema.as_ref())?;
                let right_dt = right.data_type(schema.as_ref())?;
                match (&left_dt, &right_dt) {
                    (arrow_schema::DataType::Date32, arrow_schema::DataType::Duration(_)) => {
                        let casted_right: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
                            right,
                            arrow_schema::DataType::Interval(
                                arrow_schema::IntervalUnit::MonthDayNano,
                            ),
                            None,
                        ));
                        return Ok(Arc::new(BinaryExpr::new(
                            left,
                            to_datafusion_operator(*operator),
                            casted_right,
                        )));
                    }
                    (arrow_schema::DataType::Duration(_), arrow_schema::DataType::Date32)
                        if *operator == BinaryOperator::Add =>
                    {
                        let casted_left: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
                            left,
                            arrow_schema::DataType::Interval(
                                arrow_schema::IntervalUnit::MonthDayNano,
                            ),
                            None,
                        ));
                        return Ok(Arc::new(BinaryExpr::new(
                            casted_left,
                            Operator::Plus,
                            right,
                        )));
                    }
                    (arrow_schema::DataType::Date32, dt) if dt.is_integer() => {
                        let left_i32: Arc<dyn PhysicalExpr> =
                            Arc::new(CastExpr::new(left, arrow_schema::DataType::Int32, None));
                        let right_i32: Arc<dyn PhysicalExpr> =
                            Arc::new(CastExpr::new(right, arrow_schema::DataType::Int32, None));
                        let sum: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                            left_i32,
                            to_datafusion_operator(*operator),
                            right_i32,
                        ));
                        return Ok(Arc::new(CastExpr::new(
                            sum,
                            arrow_schema::DataType::Date32,
                            None,
                        )));
                    }
                    (dt, arrow_schema::DataType::Date32)
                        if dt.is_integer() && *operator == BinaryOperator::Add =>
                    {
                        let left_i32: Arc<dyn PhysicalExpr> =
                            Arc::new(CastExpr::new(left, arrow_schema::DataType::Int32, None));
                        let right_i32: Arc<dyn PhysicalExpr> =
                            Arc::new(CastExpr::new(right, arrow_schema::DataType::Int32, None));
                        let sum: Arc<dyn PhysicalExpr> =
                            Arc::new(BinaryExpr::new(left_i32, Operator::Plus, right_i32));
                        return Ok(Arc::new(CastExpr::new(
                            sum,
                            arrow_schema::DataType::Date32,
                            None,
                        )));
                    }
                    _ => {}
                }
            }
            Ok(Arc::new(BinaryExpr::new(
                left,
                to_datafusion_operator(*operator),
                right,
            )))
        }
        ExpressionKind::Cast(cast) => {
            let child = build_physical_expression_with_map(
                graph,
                cast.expression,
                input_schema,
                multi_input,
                kernels,
            )?;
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
        ExpressionKind::Case(case) => {
            let operand = case
                .operand
                .map(|op| {
                    build_physical_expression_with_map(
                        graph,
                        op,
                        input_schema,
                        multi_input,
                        kernels,
                    )
                })
                .transpose()?;
            let when_then = case
                .when_then
                .iter()
                .map(|&(w, t)| {
                    let w = build_physical_expression_with_map(
                        graph,
                        w,
                        input_schema,
                        multi_input,
                        kernels,
                    )?;
                    let t = build_physical_expression_with_map(
                        graph,
                        t,
                        input_schema,
                        multi_input,
                        kernels,
                    )?;
                    Ok((w, t))
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let else_expr = case
                .else_expr
                .map(|e| {
                    build_physical_expression_with_map(graph, e, input_schema, multi_input, kernels)
                })
                .transpose()?;
            Ok(Arc::new(CaseExpr::try_new(operand, when_then, else_expr)?))
        }
        ExpressionKind::InList(in_list_expr) => {
            let expr = build_physical_expression_with_map(
                graph,
                in_list_expr.expression,
                input_schema,
                multi_input,
                kernels,
            )?;
            let list = in_list_expr
                .list
                .iter()
                .map(|&item| {
                    build_physical_expression_with_map(
                        graph,
                        item,
                        input_schema,
                        multi_input,
                        kernels,
                    )
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let schema = multi_input.map(|m| m.schema).unwrap_or(input_schema);
            Ok(in_list(expr, list, &in_list_expr.negated, schema.as_ref())?)
        }
        ExpressionKind::Like(like) => {
            let expr = build_physical_expression_with_map(
                graph,
                like.expression,
                input_schema,
                multi_input,
                kernels,
            )?;
            let pattern = build_physical_expression_with_map(
                graph,
                like.pattern,
                input_schema,
                multi_input,
                kernels,
            )?;
            Ok(Arc::new(LikeExpr::new(
                like.negated,
                like.case_insensitive,
                expr,
                pattern,
            )))
        }
        ExpressionKind::GetStructField(get) => {
            let child = build_physical_expression_with_map(
                graph,
                get.expression,
                input_schema,
                multi_input,
                kernels,
            )?;
            let field_name = require_symbol(graph.symbols(), get.field_name)?;
            let Deferred::Ready(return_field) = &expression.field else {
                return Err(PlanBackendError::Admission(
                    "missing ready field on GetStructField".to_string(),
                ));
            };
            let return_field = Arc::new(field_to_arrow(
                graph.symbols(),
                graph.data_types(),
                return_field,
            )?);
            let udf = datafusion::functions::core::get_field();
            let schema = multi_input.map(|m| m.schema).unwrap_or(input_schema);
            let child_field = child.return_field(schema.as_ref())?;
            let name_expr: Arc<dyn PhysicalExpr> =
                Arc::new(Literal::new(ScalarValue::Utf8(Some(field_name))));
            let name_field = Arc::new(arrow_schema::Field::new(
                "name",
                arrow_schema::DataType::Utf8,
                false,
            ));
            Ok(Arc::new(
                datafusion_physical_expr::ScalarFunctionExpr::new(
                    "get_field",
                    udf,
                    vec![child, name_expr],
                    return_field,
                    Arc::new(datafusion::config::ConfigOptions::default()),
                )
                .with_nullable(child_field.is_nullable()),
            ))
            .map(|e| {
                let _ = name_field;
                e as Arc<dyn PhysicalExpr>
            })
        }
        ExpressionKind::ExtractValue { child, extraction } => {
            let child_phys = build_physical_expression_with_map(
                graph,
                *child,
                input_schema,
                multi_input,
                kernels,
            )?;
            let ext_phys = build_physical_expression_with_map(
                graph,
                *extraction,
                input_schema,
                multi_input,
                kernels,
            )?;
            let Deferred::Ready(return_field) = &expression.field else {
                return Err(PlanBackendError::Admission(
                    "missing ready field on ExtractValue".to_string(),
                ));
            };
            let return_field = Arc::new(field_to_arrow(
                graph.symbols(),
                graph.data_types(),
                return_field,
            )?);
            let schema = multi_input.map(|m| m.schema).unwrap_or(input_schema);
            let child_dt = child_phys.data_type(schema.as_ref())?;
            match child_dt {
                arrow_schema::DataType::Struct(_) => {
                    Ok(Arc::new(datafusion_physical_expr::ScalarFunctionExpr::new(
                        "get_field",
                        datafusion::functions::core::get_field(),
                        vec![child_phys, ext_phys],
                        return_field,
                        Arc::new(datafusion::config::ConfigOptions::default()),
                    )))
                }
                arrow_schema::DataType::Map(_, _) => {
                    let map_elem_udf = Arc::new(datafusion_expr::ScalarUDF::from(
                        sail_function::scalar::collection::element::CollectionElement::map(),
                    ));
                    Ok(Arc::new(datafusion_physical_expr::ScalarFunctionExpr::new(
                        "spark_map_element",
                        map_elem_udf,
                        vec![child_phys, ext_phys],
                        return_field,
                        Arc::new(datafusion::config::ConfigOptions::default()),
                    )))
                }
                _ => {
                    // Spark array indexing `arr[i]` is 0-based; DataFusion `array_element` is 1-based Int64.
                    let idx_i64: Arc<dyn PhysicalExpr> =
                        Arc::new(datafusion_physical_expr::expressions::CastExpr::new(
                            ext_phys,
                            arrow_schema::DataType::Int64,
                            None,
                        ));
                    let one_based: Arc<dyn PhysicalExpr> =
                        Arc::new(datafusion_physical_expr::expressions::BinaryExpr::new(
                            idx_i64,
                            datafusion_expr::Operator::Plus,
                            Arc::new(datafusion_physical_expr::expressions::Literal::new(
                                ScalarValue::Int64(Some(1)),
                            )),
                        ));
                    Ok(Arc::new(datafusion_physical_expr::ScalarFunctionExpr::new(
                        "array_element",
                        datafusion::functions_nested::extract::array_element_udf(),
                        vec![child_phys, one_based],
                        return_field,
                        Arc::new(datafusion::config::ConfigOptions::default()),
                    )))
                }
            }
        }
        ExpressionKind::UpdateFields(update) => {
            let struct_phys = build_physical_expression_with_map(
                graph,
                update.struct_expr,
                input_schema,
                multi_input,
                kernels,
            )?;
            let Deferred::Ready(return_field) = &expression.field else {
                return Err(PlanBackendError::Admission(
                    "missing ready field on UpdateFields".to_string(),
                ));
            };
            let return_field = Arc::new(field_to_arrow(
                graph.symbols(),
                graph.data_types(),
                return_field,
            )?);
            let field_names = update
                .field_path
                .iter()
                .map(|&s| require_symbol(graph.symbols(), s))
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let Some(value_expr) = update.value_expr else {
                return Err(PlanBackendError::Unsupported(
                    "UpdateFields drop_field physical execution is not yet supported".to_string(),
                ));
            };
            let value_phys = build_physical_expression_with_map(
                graph,
                value_expr,
                input_schema,
                multi_input,
                kernels,
            )?;
            let udf = Arc::new(datafusion_expr::ScalarUDF::from(
                sail_function::scalar::r#struct::update_struct_field::UpdateStructField::new(
                    field_names,
                ),
            ));
            Ok(Arc::new(datafusion_physical_expr::ScalarFunctionExpr::new(
                "update_struct_field",
                udf,
                vec![struct_phys, value_phys],
                return_field,
                Arc::new(datafusion::config::ConfigOptions::default()),
            )))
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
                    build_physical_expression_with_map(
                        graph,
                        argument.expression,
                        input_schema,
                        multi_input,
                        kernels,
                    )
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let mut argument_fields = Vec::with_capacity(call.arguments.len());
            let mut argument_constants = Vec::with_capacity(call.arguments.len());
            let mut argument_names = Vec::with_capacity(call.arguments.len());
            let mut argument_aliases = Vec::with_capacity(call.arguments.len());
            for argument in &call.arguments {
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
                let arrow_field =
                    field_to_arrow(graph.symbols(), graph.data_types(), argument_field)?;
                let alias = argument
                    .name
                    .map(|sym| require_symbol(graph.symbols(), sym))
                    .transpose()?;
                argument_names.push(alias.clone().unwrap_or_else(|| arrow_field.name().clone()));
                argument_aliases.push(alias);
                argument_fields.push(Arc::new(arrow_field));
                let constant = match &argument_node.kind {
                    ExpressionKind::Literal(tv) => Some(typed_value_to_scalar(graph, *tv)?),
                    _ => None,
                };
                argument_constants.push(constant);
            }
            let schema = multi_input.map(|m| m.schema).unwrap_or(input_schema);
            let session_timezone = graph.context().semantic.session_timezone.clone();
            let context = ScalarFunctionKernelContext {
                input_schema: Arc::clone(schema),
                argument_expressions,
                argument_fields,
                argument_constants,
                argument_names,
                argument_aliases,
                return_field,
                ansi_mode: graph.context().semantic.ansi_mode,
                session_timezone,
            };
            let kernel = kernels.build_scalar_kernel(
                &primitive_name,
                definition.primitive.version,
                definition,
                &context,
            )?;
            Ok(kernel.expression)
        }
        other => Err(PlanBackendError::Admission(format!(
            "expression kind {other:?} cannot be evaluated as a scalar physical expression"
        ))),
    }
}

/// Builds a DataFusion logical `Expr` referencing `source_schema` for `TableProvider` filter
/// pushdown negotiation (`supports_filters_pushdown`) and `TableProvider::scan`.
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
                UnaryOperator::IsNull | UnaryOperator::IsUnknown => {
                    datafusion_expr::Expr::IsNull(Box::new(child))
                }
                UnaryOperator::IsNotNull | UnaryOperator::IsNotUnknown => {
                    datafusion_expr::Expr::IsNotNull(Box::new(child))
                }
                UnaryOperator::IsTrue => datafusion_expr::Expr::IsTrue(Box::new(child)),
                UnaryOperator::IsNotTrue => datafusion_expr::Expr::IsNotTrue(Box::new(child)),
                UnaryOperator::IsFalse => datafusion_expr::Expr::IsFalse(Box::new(child)),
                UnaryOperator::IsNotFalse => datafusion_expr::Expr::IsNotFalse(Box::new(child)),
                UnaryOperator::BitwiseNot => return Ok(None),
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
        ExpressionKind::InList(in_list_expr) => {
            let Some(expr) = build_datafusion_filter_expression(
                graph,
                in_list_expr.expression,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            let mut list = Vec::with_capacity(in_list_expr.list.len());
            for &item in &in_list_expr.list {
                let Some(item_expr) = build_datafusion_filter_expression(
                    graph,
                    item,
                    source_schema,
                    source_relation_schema,
                )?
                else {
                    return Ok(None);
                };
                list.push(item_expr);
            }
            Ok(Some(datafusion_expr::Expr::InList(
                datafusion_expr::expr::InList::new(Box::new(expr), list, in_list_expr.negated),
            )))
        }
        _ => Ok(None),
    }
}

pub(crate) fn to_datafusion_operator(operator: BinaryOperator) -> Operator {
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
        BinaryOperator::BitwiseAnd => Operator::BitwiseAnd,
        BinaryOperator::BitwiseOr => Operator::BitwiseOr,
        BinaryOperator::BitwiseXor => Operator::BitwiseXor,
        BinaryOperator::BitwiseShiftLeft => Operator::BitwiseShiftLeft,
        BinaryOperator::BitwiseShiftRight => Operator::BitwiseShiftRight,
        BinaryOperator::StringConcat => Operator::StringConcat,
        BinaryOperator::And => Operator::And,
        BinaryOperator::Or => Operator::Or,
        BinaryOperator::IsDistinctFrom => Operator::IsDistinctFrom,
        BinaryOperator::IsNotDistinctFrom => Operator::IsNotDistinctFrom,
        BinaryOperator::RegexMatch => Operator::RegexMatch,
        BinaryOperator::RegexNotMatch => Operator::RegexNotMatch,
    }
}
