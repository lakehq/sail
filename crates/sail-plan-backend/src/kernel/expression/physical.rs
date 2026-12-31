// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::i256;
use arrow_schema::{DataType, Field, IntervalUnit, Schema, TimeUnit};
use datafusion::arrow::compute::CastOptions;
use datafusion::config::ConfigOptions;
use datafusion::functions::core::get_field;
use datafusion::functions_nested::extract::array_element_udf;
use datafusion_common::{Result as DataFusionResult, ScalarValue};
use datafusion_expr::{Operator, ReturnFieldArgs, ScalarUDF};
use datafusion_physical_expr::expressions::{
    BinaryExpr, CaseExpr, CastExpr, Column, IsNotNullExpr, IsNullExpr, LambdaVariable, LikeExpr,
    Literal, NegativeExpr, NotExpr, TryCastExpr, in_list,
};
use datafusion_physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use sail_common::metadata::{SAIL_SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata};
use sail_function::scalar::collection::element::CollectionElement;
use sail_function::scalar::datetime::negate_duration::NegateDuration;
use sail_function::scalar::math::negative::Negative;
use sail_function::scalar::r#struct::array_struct_field::ArrayStructField;
use sail_function::scalar::r#struct::drop_struct_field::DropStructField;
use sail_function::scalar::r#struct::update_struct_field::UpdateStructField;
use sail_plan_core::graph::{
    BinaryOperator, CastNaming, ColumnReference, Deferred, ExpressionId, ExpressionKind,
    FunctionKind, FunctionPrimitiveKey, LambdaId, PlanGraph, RelationSchema, UnaryOperator,
};

use crate::arrow::{data_type_to_arrow, field_to_arrow, require_symbol, typed_value_to_scalar};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::cast::{
    build_physical_cast_with_interval_meta, build_physical_cast_with_options,
    build_positional_struct_rename_type, subminute_offset_seconds, wrap_struct_rename,
};
use crate::registry::{
    BoundFunctionImplementation, BoundFunctionLookup, FunctionKernels, FunctionPolicyOptions,
    ScalarFunctionKernelContext, parse_leased_udf_id,
};

/// Optional column remapping for multi-input expressions (such as `JoinFilter`).
pub(crate) struct MultiInputColumnMap<'a> {
    pub schema: &'a Arc<Schema>,
    pub left_count: usize,
}

/// Builds a DataFusion `PhysicalExpr` from a bound `PlanGraph` expression.
pub fn build_physical_expression(
    graph: &PlanGraph,
    id: ExpressionId,
    input_schema: &Arc<Schema>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    build_physical_expression_with_map(graph, id, input_schema, None, kernels, bound_functions)
}

/// Builds a DataFusion `PhysicalExpr` supporting both unary (`InputIndex(0)`) and binary join
/// (`InputIndex(0)` = left, `InputIndex(1)` = right) column references.
pub(crate) fn build_physical_expression_with_map(
    graph: &PlanGraph,
    id: ExpressionId,
    input_schema: &Arc<Schema>,
    multi_input: Option<&MultiInputColumnMap<'_>>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let resolver = match multi_input {
        Some(map) => ColumnResolver::Multi(map),
        None => ColumnResolver::Unary,
    };
    let env = ExprBuildEnv {
        kernels,
        bound_functions,
    };
    build_physical_expression_inner(graph, id, input_schema, resolver, &[], env)
}

#[derive(Clone, Copy)]
pub(crate) struct ExprBuildEnv<'a> {
    pub kernels: &'a dyn FunctionKernels,
    pub bound_functions: &'a dyn BoundFunctionLookup,
}

#[derive(Clone, Copy)]
pub(crate) enum ColumnResolver<'a> {
    Unary,
    Multi(&'a MultiInputColumnMap<'a>),
    Resolved(&'a RelationSchema),
}

impl<'a> ColumnResolver<'a> {
    fn effective_schema(self, input_schema: &'a Arc<Schema>) -> &'a Arc<Schema> {
        match self {
            Self::Multi(m) => m.schema,
            Self::Unary | Self::Resolved(_) => input_schema,
        }
    }
}

pub(crate) fn build_physical_expression_inner(
    graph: &PlanGraph,
    id: ExpressionId,
    input_schema: &Arc<Schema>,
    multi_input: ColumnResolver<'_>,
    lambda_vars: &[(LambdaId, usize, Arc<Field>)],
    kernels: ExprBuildEnv<'_>,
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
                    ColumnResolver::Multi(map) => {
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
                    ColumnResolver::Unary | ColumnResolver::Resolved(_) => {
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
            ColumnReference::Resolved(attribute_id) => {
                let ColumnResolver::Resolved(relation_schema) = multi_input else {
                    return Err(PlanBackendError::Admission(
                        "unbound column reference in physical expression".to_string(),
                    ));
                };
                let Some(position) = relation_schema.find_position(*attribute_id) else {
                    return Err(PlanBackendError::Admission(format!(
                        "resolved column attribute {} not found in schema",
                        attribute_id.0
                    )));
                };
                let position = position as usize;
                let field = input_schema.fields().get(position).ok_or_else(|| {
                    PlanBackendError::Admission(format!(
                        "resolved column position {position} out of bounds for schema with {} fields",
                        input_schema.fields().len()
                    ))
                })?;
                Ok(Arc::new(Column::new(field.name(), position)))
            }
            _ => Err(PlanBackendError::Admission(
                "unbound column reference in physical expression".to_string(),
            )),
        },
        ExpressionKind::OuterReference { attribute } => {
            let sentinel = format!("__sail_outer_{}", attribute.0);
            if let Ok(position) = input_schema.index_of(&sentinel) {
                Ok(Arc::new(Column::new(&sentinel, position)))
            } else {
                Err(PlanBackendError::Admission(format!(
                    "unresolved outer reference attribute {} in physical expression",
                    attribute.0
                )))
            }
        }
        ExpressionKind::Unary {
            operator,
            expression: child,
        } => {
            let child = build_physical_expression_inner(
                graph,
                *child,
                input_schema,
                multi_input,
                lambda_vars,
                kernels,
            )?;
            match operator {
                UnaryOperator::Not => Ok(Arc::new(NotExpr::new(child))),
                UnaryOperator::Negate => {
                    let schema = multi_input.effective_schema(input_schema);
                    let child_type = child.data_type(schema.as_ref())?;
                    let ansi_mode = graph.context().semantic.ansi_mode;
                    match child_type {
                        DataType::Duration(_) => {
                            let udf = ScalarUDF::from(NegateDuration::new());
                            wrap_scalar_udf_call(udf, vec![child], schema.as_ref())
                        }
                        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                            let casted: Arc<dyn PhysicalExpr> = if ansi_mode {
                                let options = CastOptions {
                                    safe: false,
                                    ..CastOptions::default()
                                };
                                Arc::new(CastExpr::new(child, DataType::Float64, Some(options)))
                            } else {
                                Arc::new(TryCastExpr::new(child, DataType::Float64))
                            };
                            let udf = ScalarUDF::from(Negative::new(ansi_mode));
                            wrap_scalar_udf_call(udf, vec![casted], schema.as_ref())
                        }
                        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
                            Ok(Arc::new(NegativeExpr::new(child)))
                        }
                        _ => {
                            let udf = ScalarUDF::from(Negative::new(ansi_mode));
                            wrap_scalar_udf_call(udf, vec![child], schema.as_ref())
                        }
                    }
                }
                UnaryOperator::BitwiseNot => {
                    let df_schema = input_schema.as_ref();
                    let child_type = child.data_type(df_schema)?;
                    let neg_one = match child_type {
                        DataType::Int8 => ScalarValue::Int8(Some(-1)),
                        DataType::Int16 => ScalarValue::Int16(Some(-1)),
                        DataType::Int32 => ScalarValue::Int32(Some(-1)),
                        DataType::Int64 => ScalarValue::Int64(Some(-1)),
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
            left: left_id,
            right: right_id,
        } => {
            let left = build_physical_expression_inner(
                graph,
                *left_id,
                input_schema,
                multi_input,
                lambda_vars,
                kernels,
            )?;
            let right = build_physical_expression_inner(
                graph,
                *right_id,
                input_schema,
                multi_input,
                lambda_vars,
                kernels,
            )?;
            let schema = multi_input.effective_schema(input_schema);
            if matches!(operator, BinaryOperator::Add | BinaryOperator::Subtract) {
                let left_dt = left.data_type(schema.as_ref())?;
                let right_dt = right.data_type(schema.as_ref())?;
                match (&left_dt, &right_dt) {
                    (DataType::Date32, DataType::Duration(_)) => {
                        let casted_right: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
                            right,
                            DataType::Interval(IntervalUnit::MonthDayNano),
                            None,
                        ));
                        return Ok(Arc::new(BinaryExpr::new(
                            left,
                            to_datafusion_operator(*operator),
                            casted_right,
                        )));
                    }
                    (DataType::Duration(_), DataType::Date32)
                        if *operator == BinaryOperator::Add =>
                    {
                        let casted_left: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
                            left,
                            DataType::Interval(IntervalUnit::MonthDayNano),
                            None,
                        ));
                        return Ok(Arc::new(BinaryExpr::new(
                            casted_left,
                            Operator::Plus,
                            right,
                        )));
                    }
                    (DataType::Date32, dt) if dt.is_integer() => {
                        let left_i32: Arc<dyn PhysicalExpr> =
                            Arc::new(CastExpr::new(left, DataType::Int32, None));
                        let right_i32: Arc<dyn PhysicalExpr> =
                            Arc::new(CastExpr::new(right, DataType::Int32, None));
                        let sum: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                            left_i32,
                            to_datafusion_operator(*operator),
                            right_i32,
                        ));
                        return Ok(Arc::new(CastExpr::new(sum, DataType::Date32, None)));
                    }
                    (dt, DataType::Date32)
                        if dt.is_integer() && *operator == BinaryOperator::Add =>
                    {
                        let left_i32: Arc<dyn PhysicalExpr> =
                            Arc::new(CastExpr::new(left, DataType::Int32, None));
                        let right_i32: Arc<dyn PhysicalExpr> =
                            Arc::new(CastExpr::new(right, DataType::Int32, None));
                        let sum: Arc<dyn PhysicalExpr> =
                            Arc::new(BinaryExpr::new(left_i32, Operator::Plus, right_i32));
                        return Ok(Arc::new(CastExpr::new(sum, DataType::Date32, None)));
                    }
                    _ => {}
                }
            }
            let is_cmp = matches!(
                operator,
                BinaryOperator::Equal
                    | BinaryOperator::NotEqual
                    | BinaryOperator::LessThan
                    | BinaryOperator::LessThanOrEqual
                    | BinaryOperator::GreaterThan
                    | BinaryOperator::GreaterThanOrEqual
                    | BinaryOperator::IsDistinctFrom
                    | BinaryOperator::IsNotDistinctFrom
            );
            if is_cmp {
                if let Some((unwrapped, wall)) = try_unwrap_ntz_comparison_pair(
                    graph,
                    *left_id,
                    &right,
                    input_schema,
                    multi_input,
                    lambda_vars,
                    kernels,
                )? {
                    return Ok(Arc::new(BinaryExpr::new(
                        unwrapped,
                        to_datafusion_operator(*operator),
                        wall,
                    )));
                }
                if let Some((unwrapped, wall)) = try_unwrap_ntz_comparison_pair(
                    graph,
                    *right_id,
                    &left,
                    input_schema,
                    multi_input,
                    lambda_vars,
                    kernels,
                )? {
                    return Ok(Arc::new(BinaryExpr::new(
                        wall,
                        to_datafusion_operator(*operator),
                        unwrapped,
                    )));
                }
            }
            if is_cmp
                && let (Ok(left_dt), Ok(right_dt)) = (
                    left.data_type(schema.as_ref()),
                    right.data_type(schema.as_ref()),
                )
            {
                if contains_list_view(&left_dt) || contains_list_view(&right_dt) {
                    let target_left = normalize_list_view_recursive(&left_dt);
                    let target_right = normalize_list_view_recursive(&right_dt);
                    let left: Arc<dyn PhysicalExpr> = if left_dt == target_left {
                        left
                    } else {
                        Arc::new(CastExpr::new(left, target_left.clone(), None))
                    };
                    let right: Arc<dyn PhysicalExpr> = if right_dt == target_right {
                        right
                    } else {
                        Arc::new(CastExpr::new(right, target_right.clone(), None))
                    };
                    let right = if target_left != target_right {
                        let renamed =
                            build_positional_struct_rename_type(&target_right, &target_left);
                        if renamed != target_right {
                            wrap_struct_rename(right, renamed, schema.as_ref())?
                        } else {
                            right
                        }
                    } else {
                        right
                    };
                    return Ok(Arc::new(BinaryExpr::new(
                        left,
                        to_datafusion_operator(*operator),
                        right,
                    )));
                }
                if let (DataType::Struct(left_fields), DataType::Struct(right_fields)) =
                    (&left_dt, &right_dt)
                    && left_fields.len() == right_fields.len()
                {
                    let renamed = build_positional_struct_rename_type(&right_dt, &left_dt);
                    let right = if renamed != right_dt {
                        wrap_struct_rename(right, renamed, schema.as_ref())?
                    } else {
                        right
                    };
                    return Ok(Arc::new(BinaryExpr::new(
                        left,
                        to_datafusion_operator(*operator),
                        right,
                    )));
                }
                if left_dt != right_dt
                    && matches!(
                        &left_dt,
                        DataType::Decimal32(_, _)
                            | DataType::Decimal64(_, _)
                            | DataType::Decimal128(_, _)
                            | DataType::Decimal256(_, _)
                    )
                    && matches!(
                        &right_dt,
                        DataType::Decimal32(_, _)
                            | DataType::Decimal64(_, _)
                            | DataType::Decimal128(_, _)
                            | DataType::Decimal256(_, _)
                    )
                {
                    let target_dt = match (&left_dt, &right_dt) {
                        (DataType::Decimal256(p, s), _) | (_, DataType::Decimal256(p, s)) => {
                            DataType::Decimal256(*p, *s)
                        }
                        (DataType::Decimal128(p, s), _) | (_, DataType::Decimal128(p, s)) => {
                            DataType::Decimal128(*p, *s)
                        }
                        (DataType::Decimal64(p, s), _) | (_, DataType::Decimal64(p, s)) => {
                            DataType::Decimal64(*p, *s)
                        }
                        _ => left_dt.clone(),
                    };
                    let left: Arc<dyn PhysicalExpr> = if left_dt == target_dt {
                        left
                    } else {
                        Arc::new(CastExpr::new(left, target_dt.clone(), None))
                    };
                    let right: Arc<dyn PhysicalExpr> = if right_dt == target_dt {
                        right
                    } else {
                        Arc::new(CastExpr::new(right, target_dt, None))
                    };
                    return Ok(Arc::new(BinaryExpr::new(
                        left,
                        to_datafusion_operator(*operator),
                        right,
                    )));
                }
            }
            let right = if !graph.context().semantic.ansi_mode
                && matches!(operator, BinaryOperator::Divide | BinaryOperator::Modulo)
                && let Ok(right_dt) = right.data_type(schema.as_ref())
                && let Some(zero_scalar) = zero_scalar_for_type(&right_dt)
            {
                let null_scalar = ScalarValue::try_from(&right_dt)?;
                let is_zero: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                    Arc::clone(&right),
                    Operator::Eq,
                    Arc::new(Literal::new(zero_scalar)),
                ));
                Arc::new(CaseExpr::try_new(
                    None,
                    vec![(is_zero, Arc::new(Literal::new(null_scalar)))],
                    Some(right),
                )?)
            } else {
                right
            };
            Ok(Arc::new(BinaryExpr::new(
                left,
                to_datafusion_operator(*operator),
                right,
            )))
        }
        ExpressionKind::Cast(cast) => {
            let child = build_physical_expression_inner(
                graph,
                cast.expression,
                input_schema,
                multi_input,
                lambda_vars,
                kernels,
            )?;
            let schema = multi_input.effective_schema(input_schema);
            let target_type =
                data_type_to_arrow(graph.symbols(), graph.data_types(), cast.target_type)?;
            let target_name = child
                .return_field(schema.as_ref())
                .map(|f| f.name().clone())
                .unwrap_or_else(|_| "cast".to_string());
            let target_field = Field::new(target_name, target_type, true);
            let source_interval_meta =
                extract_spark_interval_meta(graph, cast.expression, &child, schema.as_ref());
            build_physical_cast_with_options(
                child,
                &target_field,
                cast.is_try,
                graph.context().semantic.ansi_mode,
                &graph.context().semantic.session_timezone,
                schema.as_ref(),
                source_interval_meta,
                cast.naming == CastNaming::ByName,
                graph.context().semantic.case_sensitive,
            )
        }
        ExpressionKind::Case(case) => {
            let operand = case
                .operand
                .map(|op| {
                    build_physical_expression_inner(
                        graph,
                        op,
                        input_schema,
                        multi_input,
                        lambda_vars,
                        kernels,
                    )
                })
                .transpose()?;
            let when_then = case
                .when_then
                .iter()
                .map(|&(w, t)| {
                    let w = build_physical_expression_inner(
                        graph,
                        w,
                        input_schema,
                        multi_input,
                        lambda_vars,
                        kernels,
                    )?;
                    let t = build_physical_expression_inner(
                        graph,
                        t,
                        input_schema,
                        multi_input,
                        lambda_vars,
                        kernels,
                    )?;
                    Ok((w, t))
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let else_expression = case
                .else_expression
                .map(|e| {
                    build_physical_expression_inner(
                        graph,
                        e,
                        input_schema,
                        multi_input,
                        lambda_vars,
                        kernels,
                    )
                })
                .transpose()?;
            Ok(Arc::new(CaseExpr::try_new(
                operand,
                when_then,
                else_expression,
            )?))
        }
        ExpressionKind::InList(in_list_expr) => {
            let list = in_list_expr
                .list
                .iter()
                .map(|&item| {
                    build_physical_expression_inner(
                        graph,
                        item,
                        input_schema,
                        multi_input,
                        lambda_vars,
                        kernels,
                    )
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let schema = multi_input.effective_schema(input_schema);
            if let Some((unwrapped, walls)) = try_unwrap_ntz_in_list(
                graph,
                in_list_expr.expression,
                &list,
                input_schema,
                multi_input,
                lambda_vars,
                kernels,
            )? {
                return Ok(in_list(
                    unwrapped,
                    walls,
                    &in_list_expr.negated,
                    schema.as_ref(),
                )?);
            }
            let expr = build_physical_expression_inner(
                graph,
                in_list_expr.expression,
                input_schema,
                multi_input,
                lambda_vars,
                kernels,
            )?;
            Ok(in_list(expr, list, &in_list_expr.negated, schema.as_ref())?)
        }
        ExpressionKind::Like(like) => {
            let expr = build_physical_expression_inner(
                graph,
                like.expression,
                input_schema,
                multi_input,
                lambda_vars,
                kernels,
            )?;
            let pattern = build_physical_expression_inner(
                graph,
                like.pattern,
                input_schema,
                multi_input,
                lambda_vars,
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
            let child = build_physical_expression_inner(
                graph,
                get.expression,
                input_schema,
                multi_input,
                lambda_vars,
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
            let udf = get_field();
            let schema = multi_input.effective_schema(input_schema);
            let child_field = child.return_field(schema.as_ref())?;
            let resolved_name = if let DataType::Struct(fields) = child_field.data_type() {
                fields
                    .iter()
                    .find(|f| f.name() == &field_name)
                    .or_else(|| {
                        (!graph.context().semantic.case_sensitive).then(|| {
                            fields
                                .iter()
                                .find(|f| f.name().eq_ignore_ascii_case(&field_name))
                        })?
                    })
                    .map(|f| f.name().clone())
                    .unwrap_or(field_name)
            } else {
                field_name
            };
            let name_expr: Arc<dyn PhysicalExpr> =
                Arc::new(Literal::new(ScalarValue::Utf8(Some(resolved_name))));
            let is_nullable = child_field.is_nullable() || return_field.is_nullable();
            Ok(Arc::new(
                ScalarFunctionExpr::new(
                    "get_field",
                    udf,
                    vec![child, name_expr],
                    return_field,
                    Arc::new(ConfigOptions::default()),
                )
                .with_nullable(is_nullable),
            ))
        }
        ExpressionKind::ExtractValue { child, extraction } => {
            let child_phys = build_physical_expression_inner(
                graph,
                *child,
                input_schema,
                multi_input,
                lambda_vars,
                kernels,
            )?;
            let ext_phys = build_physical_expression_inner(
                graph,
                *extraction,
                input_schema,
                multi_input,
                lambda_vars,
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
            let schema = multi_input.effective_schema(input_schema);
            let child_dt = child_phys.data_type(schema.as_ref())?;
            match child_dt {
                DataType::Struct(fields) => {
                    let req_name = ext_phys
                        .downcast_ref::<Literal>()
                        .and_then(|l| match l.value() {
                            ScalarValue::Utf8(Some(s))
                            | ScalarValue::LargeUtf8(Some(s))
                            | ScalarValue::Utf8View(Some(s)) => Some(s.clone()),
                            _ => None,
                        })
                        .unwrap_or_else(|| return_field.name().clone());
                    let resolved_name = fields
                        .iter()
                        .find(|f| f.name() == &req_name)
                        .or_else(|| {
                            (!graph.context().semantic.case_sensitive).then(|| {
                                fields
                                    .iter()
                                    .find(|f| f.name().eq_ignore_ascii_case(&req_name))
                            })?
                        })
                        .map(|f| f.name().clone())
                        .unwrap_or(req_name);
                    let field_lit: Arc<dyn PhysicalExpr> =
                        Arc::new(Literal::new(ScalarValue::Utf8(Some(resolved_name))));
                    Ok(Arc::new(ScalarFunctionExpr::new(
                        "get_field",
                        get_field(),
                        vec![child_phys, field_lit],
                        return_field,
                        Arc::new(ConfigOptions::default()),
                    )))
                }
                DataType::Map(_, _) => {
                    let ext_phys = if !graph.context().semantic.ansi_mode
                        && let Some(ext_expr) = graph.expression(*extraction)
                        && let ExpressionKind::Cast(cast) = &ext_expr.kind
                        && cast.is_try
                        && let Deferred::Ready(target_field) = &ext_expr.field
                    {
                        let inner_phys = build_physical_expression_inner(
                            graph,
                            cast.expression,
                            input_schema,
                            multi_input,
                            lambda_vars,
                            kernels,
                        )?;
                        let target_arrow =
                            field_to_arrow(graph.symbols(), graph.data_types(), target_field)?;
                        build_physical_cast_with_interval_meta(
                            inner_phys,
                            &target_arrow,
                            false,
                            false,
                            &graph.context().semantic.session_timezone,
                            schema.as_ref(),
                            None,
                        )?
                    } else {
                        ext_phys
                    };
                    let map_elem_udf = Arc::new(ScalarUDF::from(CollectionElement::map()));
                    Ok(Arc::new(ScalarFunctionExpr::new(
                        "spark_map_element",
                        map_elem_udf,
                        vec![child_phys, ext_phys],
                        return_field,
                        Arc::new(ConfigOptions::default()),
                    )))
                }
                DataType::List(item)
                | DataType::LargeList(item)
                | DataType::FixedSizeList(item, _)
                    if matches!(item.data_type(), DataType::Struct(_))
                        && matches!(
                            ext_phys.downcast_ref::<Literal>().map(|l| l.value()),
                            Some(
                                ScalarValue::Utf8(Some(_))
                                    | ScalarValue::LargeUtf8(Some(_))
                                    | ScalarValue::Utf8View(Some(_))
                            )
                        ) =>
                {
                    let udf = Arc::new(ScalarUDF::from(ArrayStructField::new()));
                    let field_lit: Arc<dyn PhysicalExpr> = if let DataType::Struct(fields) =
                        item.data_type()
                        && let Some(lit) = ext_phys.downcast_ref::<Literal>()
                        && let ScalarValue::Utf8(Some(req_name)) = lit.value()
                        && let Some(matched) = fields.iter().find(|f| {
                            f.name() == req_name
                                || (!graph.context().semantic.case_sensitive
                                    && f.name().eq_ignore_ascii_case(req_name))
                        }) {
                        Arc::new(Literal::new(ScalarValue::Utf8(Some(
                            matched.name().clone(),
                        ))))
                    } else {
                        ext_phys
                    };
                    Ok(Arc::new(ScalarFunctionExpr::new(
                        "array_struct_field",
                        udf,
                        vec![child_phys, field_lit],
                        return_field,
                        Arc::new(ConfigOptions::default()),
                    )))
                }
                _ => {
                    // Spark array indexing `arr[i]` is 0-based. DataFusion `array_element` is 1-based `Int64`.
                    let folded_zero_based =
                        ext_phys
                            .downcast_ref::<Literal>()
                            .and_then(|lit| match lit.value() {
                                ScalarValue::Int8(Some(v)) => Some(Some(i64::from(*v))),
                                ScalarValue::Int16(Some(v)) => Some(Some(i64::from(*v))),
                                ScalarValue::Int32(Some(v)) => Some(Some(i64::from(*v))),
                                ScalarValue::Int64(Some(v)) => Some(Some(*v)),
                                ScalarValue::Null
                                | ScalarValue::Int8(None)
                                | ScalarValue::Int16(None)
                                | ScalarValue::Int32(None)
                                | ScalarValue::Int64(None) => Some(None),
                                _ => None,
                            });
                    let idx_i64: Arc<dyn PhysicalExpr> = match folded_zero_based {
                        Some(v) => Arc::new(Literal::new(ScalarValue::Int64(v))),
                        None => {
                            Arc::new(CastExpr::new(Arc::clone(&ext_phys), DataType::Int64, None))
                        }
                    };
                    let one_based: Arc<dyn PhysicalExpr> = match folded_zero_based {
                        Some(v) => Arc::new(Literal::new(ScalarValue::Int64(
                            v.map(|n| n.saturating_add(1)),
                        ))),
                        None => Arc::new(BinaryExpr::new(
                            Arc::clone(&idx_i64),
                            Operator::Plus,
                            Arc::new(Literal::new(ScalarValue::Int64(Some(1)))),
                        )),
                    };
                    let array_elem_return_field = match &child_dt {
                        DataType::List(item)
                        | DataType::LargeList(item)
                        | DataType::FixedSizeList(item, _)
                        | DataType::ListView(item)
                        | DataType::LargeListView(item) => Arc::new(
                            return_field
                                .as_ref()
                                .clone()
                                .with_data_type(item.data_type().clone()),
                        ),
                        _ => return_field,
                    };
                    let element: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
                        "array_element",
                        array_element_udf(),
                        vec![Arc::clone(&child_phys), one_based],
                        Arc::clone(&array_elem_return_field),
                        Arc::new(ConfigOptions::default()),
                    ));
                    if graph.context().semantic.ansi_mode {
                        let config_opts = Arc::new(ConfigOptions::default());
                        let len_u64: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
                            "array_length",
                            datafusion::functions_nested::length::array_length_udf(),
                            vec![Arc::clone(&child_phys)],
                            Arc::new(Field::new("array_length", DataType::UInt64, true)),
                            Arc::clone(&config_opts),
                        ));
                        let length: Arc<dyn PhysicalExpr> =
                            Arc::new(CastExpr::new(len_u64, DataType::Int64, None));
                        let idx_str: Arc<dyn PhysicalExpr> =
                            Arc::new(CastExpr::new(Arc::clone(&idx_i64), DataType::Utf8, None));
                        let len_str: Arc<dyn PhysicalExpr> =
                            Arc::new(CastExpr::new(Arc::clone(&length), DataType::Utf8, None));
                        let message: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
                            "concat",
                            datafusion::functions::string::concat(),
                            vec![
                                Arc::new(Literal::new(ScalarValue::Utf8(Some(
                                    "[INVALID_ARRAY_INDEX] The index ".to_string(),
                                )))),
                                idx_str,
                                Arc::new(Literal::new(ScalarValue::Utf8(Some(
                                    " is out of bounds. The array has ".to_string(),
                                )))),
                                len_str,
                                Arc::new(Literal::new(ScalarValue::Utf8(Some(
                                    " elements. Use the SQL function `get()` to tolerate accessing element at invalid index and return NULL instead.".to_string(),
                                )))),
                            ],
                            Arc::new(Field::new("concat", DataType::Utf8, true)),
                            Arc::clone(&config_opts),
                        ));
                        let raise_udf = Arc::new(ScalarUDF::from(
                            sail_function::scalar::misc::raise_error::RaiseError::new(),
                        ));
                        let raise_expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
                            "raise_error",
                            raise_udf,
                            vec![message],
                            Arc::new(Field::new("raise_error", DataType::Null, true)),
                            config_opts,
                        ));
                        let error_expr: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
                            raise_expr,
                            array_elem_return_field.data_type().clone(),
                            None,
                        ));
                        let arr_not_null: Arc<dyn PhysicalExpr> =
                            Arc::new(IsNotNullExpr::new(child_phys));
                        let out_of_bounds: Arc<dyn PhysicalExpr> = match folded_zero_based {
                            Some(Some(i)) if i < 0 => arr_not_null,
                            Some(Some(_)) => Arc::new(BinaryExpr::new(
                                arr_not_null,
                                Operator::And,
                                Arc::new(BinaryExpr::new(length, Operator::LtEq, idx_i64)),
                            )),
                            Some(None) => Arc::new(Literal::new(ScalarValue::Boolean(Some(false)))),
                            None => {
                                let idx_neg: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                                    Arc::clone(&idx_i64),
                                    Operator::Lt,
                                    Arc::new(Literal::new(ScalarValue::Int64(Some(0)))),
                                ));
                                let idx_ge_len: Arc<dyn PhysicalExpr> =
                                    Arc::new(BinaryExpr::new(length, Operator::LtEq, idx_i64));
                                let bad_idx: Arc<dyn PhysicalExpr> =
                                    Arc::new(BinaryExpr::new(idx_neg, Operator::Or, idx_ge_len));
                                Arc::new(BinaryExpr::new(arr_not_null, Operator::And, bad_idx))
                            }
                        };
                        Ok(Arc::new(CaseExpr::try_new(
                            None,
                            vec![(out_of_bounds, error_expr)],
                            Some(element),
                        )?))
                    } else {
                        Ok(element)
                    }
                }
            }
        }
        ExpressionKind::UpdateFields(update) => {
            let struct_phys = build_physical_expression_inner(
                graph,
                update.struct_expression,
                input_schema,
                multi_input,
                lambda_vars,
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
            let Some(value_expression) = update.value_expression else {
                let udf = Arc::new(ScalarUDF::from(DropStructField::new(field_names)));
                return Ok(Arc::new(ScalarFunctionExpr::new(
                    "drop_struct_field",
                    udf,
                    vec![struct_phys],
                    return_field,
                    Arc::new(ConfigOptions::default()),
                )));
            };
            let value_phys = build_physical_expression_inner(
                graph,
                value_expression,
                input_schema,
                multi_input,
                lambda_vars,
                kernels,
            )?;
            let udf = Arc::new(ScalarUDF::from(UpdateStructField::new(field_names)));
            Ok(Arc::new(ScalarFunctionExpr::new(
                "update_struct_field",
                udf,
                vec![struct_phys, value_phys],
                return_field,
                Arc::new(ConfigOptions::default()),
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
            if !matches!(
                definition.kind,
                FunctionKind::Scalar | FunctionKind::Generator
            ) {
                return Err(PlanBackendError::Admission(format!(
                    "expected scalar or generator function kind, got {:?}",
                    definition.kind
                )));
            }
            let primitive_name = require_symbol(graph.symbols(), definition.primitive.name)?;
            if definition.primitive.version != FunctionPrimitiveKey::DEFAULT_VERSION {
                return Err(PlanBackendError::MissingKernel {
                    name: primitive_name,
                    version: definition.primitive.version,
                });
            }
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
                    build_physical_expression_inner(
                        graph,
                        argument.expression,
                        input_schema,
                        multi_input,
                        lambda_vars,
                        kernels,
                    )
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let mut argument_fields = Vec::with_capacity(call.arguments.len());
            let mut argument_constants = Vec::with_capacity(call.arguments.len());
            let mut argument_names = Vec::with_capacity(call.arguments.len());
            let mut argument_aliases = Vec::with_capacity(call.arguments.len());
            let mut argument_lambdas = Vec::with_capacity(call.arguments.len());
            for (arg_idx, argument) in call.arguments.iter().enumerate() {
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
                let mut arrow_field =
                    field_to_arrow(graph.symbols(), graph.data_types(), argument_field)?;
                if let Ok(phys_field) = argument_expressions[arg_idx].return_field(input_schema)
                    && matches!(
                        phys_field.data_type(),
                        DataType::ListView(_) | DataType::LargeListView(_)
                    )
                {
                    arrow_field = arrow_field.with_data_type(phys_field.data_type().clone());
                }
                if let Some(Some(meta)) = call.argument_metadata.get(arg_idx) {
                    let mut map = HashMap::with_capacity(meta.entries.len());
                    for entry in &meta.entries {
                        let k = require_symbol(graph.symbols(), entry.key)?;
                        let v = require_symbol(graph.symbols(), entry.value)?;
                        map.insert(k, v);
                    }
                    arrow_field = arrow_field.with_metadata(map);
                }
                let alias = argument
                    .name
                    .map(|sym| require_symbol(graph.symbols(), sym))
                    .transpose()?;
                let (is_column, extracted_name) = match &argument_node.kind {
                    ExpressionKind::Column(_) | ExpressionKind::LambdaVariable { .. } => {
                        (true, None)
                    }
                    ExpressionKind::GetStructField(get) => {
                        (true, Some(require_symbol(graph.symbols(), get.field_name)?))
                    }
                    ExpressionKind::ExtractValue { child, extraction } => {
                        let child_is_struct = graph
                            .expression_field(*child)
                            .and_then(|f| graph.data_type(f.data_type))
                            .is_some_and(|dt| {
                                matches!(dt, sail_plan_core::graph::DataType::Struct { .. })
                            });
                        let ext_name = if child_is_struct {
                            match graph.expression(*extraction).map(|e| &e.kind) {
                                Some(ExpressionKind::Literal(tv)) => {
                                    match tv.value.and_then(|v| graph.value(v)) {
                                        Some(sail_plan_core::graph::Value::Utf8(sym)) => {
                                            Some(require_symbol(graph.symbols(), *sym)?)
                                        }
                                        _ => None,
                                    }
                                }
                                _ => None,
                            }
                        } else {
                            None
                        };
                        (ext_name.is_some(), ext_name)
                    }
                    _ => (false, None),
                };
                argument_names.push(if let Some(alias) = &alias {
                    alias.clone()
                } else if let Some(ext_name) = extracted_name {
                    ext_name
                } else if is_column {
                    arrow_field.name().clone()
                } else {
                    String::new()
                });
                argument_aliases.push(alias);
                argument_fields.push(Arc::new(arrow_field));
                let lambda_parameters = match &argument_node.kind {
                    ExpressionKind::Lambda(lambda) => Some(
                        lambda
                            .parameters
                            .iter()
                            .map(|p| {
                                p.name
                                    .last()
                                    .map(|sym| require_symbol(graph.symbols(), *sym))
                                    .transpose()
                                    .map(|opt| opt.unwrap_or_else(|| "_".to_string()))
                            })
                            .collect::<PlanBackendResult<Vec<_>>>()?,
                    ),
                    _ => None,
                };
                argument_lambdas.push(lambda_parameters);
                let constant = match &argument_node.kind {
                    ExpressionKind::Literal(tv) => Some(typed_value_to_scalar(graph, *tv)?),
                    _ => match call.argument_constants.get(arg_idx).and_then(|v| *v) {
                        Some(tv) => Some(typed_value_to_scalar(graph, tv)?),
                        None => None,
                    },
                };
                argument_constants.push(constant);
            }
            let schema = multi_input.effective_schema(input_schema);
            let session_timezone = graph.context().semantic.session_timezone.clone();
            let bound_function = if let Some(bound_id) = parse_leased_udf_id(&primitive_name) {
                let implementation = kernels
                    .bound_functions
                    .bound_function(bound_id)
                    .ok_or_else(|| {
                        PlanBackendError::MissingBinding(format!(
                            "missing leased scalar UDF {}",
                            bound_id.0
                        ))
                    })?;
                if !matches!(implementation, BoundFunctionImplementation::Scalar(_)) {
                    return Err(PlanBackendError::MissingBinding(format!(
                        "leased function {} is not a scalar UDF",
                        bound_id.0
                    )));
                }
                Some(implementation.clone())
            } else {
                None
            };
            let context = ScalarFunctionKernelContext {
                input_schema: Arc::clone(schema),
                argument_expressions,
                argument_fields,
                argument_constants,
                argument_names,
                argument_aliases,
                argument_lambdas,
                return_field,
                ansi_mode: graph.context().semantic.ansi_mode,
                session_timezone,
                operation_timestamp_microseconds: graph
                    .context()
                    .semantic
                    .operation_timestamp_microseconds,
                policy_options: FunctionPolicyOptions::from_semantic(&graph.context().semantic),
                bound_function,
            };
            let kernel = kernels.kernels.build_scalar_kernel(
                &primitive_name,
                definition.primitive.version,
                definition,
                &context,
            )?;
            Ok(kernel.expression)
        }
        ExpressionKind::Lambda(lambda) => {
            let base_schema = multi_input.effective_schema(input_schema);
            let base_len = base_schema.fields().len();
            let mut extended_fields: Vec<Arc<Field>> =
                base_schema.fields().iter().cloned().collect();
            let mut next_lambda_vars = lambda_vars.to_vec();
            for (idx, param) in lambda.parameters.iter().enumerate() {
                let param_field = match &param.field {
                    Deferred::Ready(f) => {
                        Arc::new(field_to_arrow(graph.symbols(), graph.data_types(), f)?)
                    }
                    Deferred::Pending(_) => {
                        let name = param
                            .name
                            .last()
                            .and_then(|s| require_symbol(graph.symbols(), *s).ok())
                            .unwrap_or_else(|| format!("_p{idx}"));
                        Arc::new(Field::new(name, DataType::Null, true))
                    }
                };
                let slot_idx = base_len + idx;
                extended_fields.push(Arc::clone(&param_field));
                next_lambda_vars.push((param.id, slot_idx, param_field));
            }
            let extended_schema = Arc::new(Schema::new_with_metadata(
                extended_fields,
                base_schema.metadata().clone(),
            ));
            let next_multi_map = match multi_input {
                ColumnResolver::Multi(m) => Some(MultiInputColumnMap {
                    schema: &extended_schema,
                    left_count: m.left_count,
                }),
                ColumnResolver::Unary | ColumnResolver::Resolved(_) => None,
            };
            let next_resolver = match (&next_multi_map, multi_input) {
                (Some(map), _) => ColumnResolver::Multi(map),
                (None, ColumnResolver::Resolved(rs)) => ColumnResolver::Resolved(rs),
                _ => ColumnResolver::Unary,
            };
            build_physical_expression_inner(
                graph,
                lambda.body,
                &extended_schema,
                next_resolver,
                &next_lambda_vars,
                kernels,
            )
        }
        ExpressionKind::LambdaVariable { id, .. } => {
            let Some(lid) = id else {
                return Err(PlanBackendError::Admission(
                    "unbound lambda variable in physical expression".to_string(),
                ));
            };
            let (_, slot_idx, field) = lambda_vars
                .iter()
                .rev()
                .find(|(param_id, _, _)| param_id == lid)
                .ok_or_else(|| {
                    PlanBackendError::Admission(format!(
                        "lambda variable id {} not found in scope",
                        lid.0
                    ))
                })?;
            Ok(Arc::new(LambdaVariable::new(*slot_idx, Arc::clone(field))))
        }
        other => Err(PlanBackendError::Admission(format!(
            "expression kind {other:?} cannot be evaluated as a scalar physical expression"
        ))),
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

pub(crate) fn wrap_scalar_udf_call(
    udf: ScalarUDF,
    args: Vec<Arc<dyn PhysicalExpr>>,
    schema: &Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let arg_fields: Vec<Arc<Field>> = args
        .iter()
        .map(|arg| arg.return_field(schema))
        .collect::<DataFusionResult<Vec<_>>>()?;
    let scalar_args: Vec<Option<ScalarValue>> = args
        .iter()
        .map(|arg| arg.downcast_ref::<Literal>().map(|lit| lit.value().clone()))
        .collect();
    let scalar_refs: Vec<Option<&ScalarValue>> = scalar_args.iter().map(|s| s.as_ref()).collect();
    let return_field = udf.return_field_from_args(ReturnFieldArgs {
        arg_fields: &arg_fields,
        scalar_arguments: &scalar_refs,
    })?;
    let name = udf.name().to_string();
    Ok(Arc::new(ScalarFunctionExpr::new(
        &name,
        Arc::new(udf),
        args,
        return_field,
        Arc::new(ConfigOptions::default()),
    )))
}

fn zero_scalar_for_type(dt: &DataType) -> Option<ScalarValue> {
    match dt {
        DataType::Decimal128(p, s) => Some(ScalarValue::Decimal128(Some(0), *p, *s)),
        DataType::Decimal256(p, s) => Some(ScalarValue::Decimal256(Some(i256::ZERO), *p, *s)),
        _ => ScalarValue::new_zero(dt).ok(),
    }
}

fn extract_spark_interval_meta(
    graph: &PlanGraph,
    id: ExpressionId,
    child: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> Option<String> {
    if let Some(meta) = graph.expression(id).and_then(|e| match &e.field {
        Deferred::Ready(f) => f.metadata.entries.iter().find_map(|entry| {
            let key = graph.symbols().get(entry.key)?;
            if key == SAIL_SPARK_INTERVAL_METADATA_KEY {
                graph.symbols().get(entry.value).map(str::to_owned)
            } else {
                None
            }
        }),
        Deferred::Pending(_) => None,
    }) {
        return Some(meta);
    }
    if let Some(meta) = child
        .return_field(schema)
        .ok()
        .and_then(|f| f.metadata().get(SAIL_SPARK_INTERVAL_METADATA_KEY).cloned())
    {
        return Some(meta);
    }
    let dt = child.data_type(schema).ok()?;
    if !matches!(
        dt,
        DataType::Duration(TimeUnit::Microsecond) | DataType::Interval(IntervalUnit::YearMonth)
    ) {
        return None;
    }
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    let mut combined: Option<SparkIntervalMetadata> = None;
    let _ = child.apply(|node| {
        if let Ok(field) = node.return_field(schema)
            && let Some(raw) = field.metadata().get(SAIL_SPARK_INTERVAL_METADATA_KEY)
            && let Ok(cand) = SparkIntervalMetadata::from_json(raw)
        {
            combined = match combined {
                None => Some(cand),
                Some(cur) => cur.wider(cand),
            };
            return Ok(TreeNodeRecursion::Jump);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    if let Some(meta) = combined {
        return meta.to_json().ok();
    }
    // Also walk PlanGraph children in case metadata was carried on graph fields before lowering.
    let mut stack = vec![id];
    let mut graph_combined: Option<SparkIntervalMetadata> = None;
    let mut visited = 0usize;
    while let Some(cur_id) = stack.pop() {
        visited += 1;
        if visited > 64 {
            break;
        }
        let Some(expr) = graph.expression(cur_id) else {
            continue;
        };
        if let Deferred::Ready(f) = &expr.field
            && let Some(raw) = f.metadata.entries.iter().find_map(|entry| {
                let key = graph.symbols().get(entry.key)?;
                if key == SAIL_SPARK_INTERVAL_METADATA_KEY {
                    graph.symbols().get(entry.value)
                } else {
                    None
                }
            })
            && let Ok(cand) = SparkIntervalMetadata::from_json(raw)
        {
            graph_combined = match graph_combined {
                None => Some(cand),
                Some(cur) => cur.wider(cand),
            };
            continue;
        }
        expr.push_children(&mut stack);
    }
    graph_combined.and_then(|m| m.to_json().ok())
}

pub(crate) fn graph_expression_arrow_type(graph: &PlanGraph, id: ExpressionId) -> Option<DataType> {
    let expr = graph.expression(id)?;
    let Deferred::Ready(field) = &expr.field else {
        return None;
    };
    data_type_to_arrow(graph.symbols(), graph.data_types(), field.data_type).ok()
}

fn is_foldable_graph_expr(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(id) else {
        return false;
    };
    if matches!(&expr.properties, Deferred::Ready(p) if p.volatile) {
        return false;
    }
    match &expr.kind {
        ExpressionKind::Literal(_) => true,
        ExpressionKind::Cast(cast) => is_foldable_graph_expr(graph, cast.expression),
        ExpressionKind::Unary { expression, .. } => is_foldable_graph_expr(graph, *expression),
        ExpressionKind::Binary { left, right, .. } => {
            is_foldable_graph_expr(graph, *left) && is_foldable_graph_expr(graph, *right)
        }
        ExpressionKind::FunctionCall(call) => {
            if call.arguments.is_empty()
                && let Deferred::Ready(fn_id) = call.function
                && let Some(def) = graph.resources().function(fn_id)
                && let Some(name) = graph.symbols().get(def.primitive.name)
            {
                let lower = name.to_ascii_lowercase();
                if matches!(
                    lower.as_str(),
                    "current_timestamp"
                        | "now"
                        | "current_date"
                        | "current_time"
                        | "localtimestamp"
                        | "spark.scalar.current_timestamp"
                        | "spark.scalar.now"
                        | "spark.scalar.current_date"
                        | "spark.scalar.current_time"
                        | "spark.scalar.localtimestamp"
                ) {
                    return false;
                }
            }
            call.arguments
                .iter()
                .all(|arg| is_foldable_graph_expr(graph, arg.expression))
        }
        _ => false,
    }
}

fn is_foldable_physical_expr(expr: &Arc<dyn PhysicalExpr>) -> bool {
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    let mut foldable = true;
    let _ = expr.apply(|node| {
        if node.downcast_ref::<Column>().is_some()
            || node.downcast_ref::<LambdaVariable>().is_some()
        {
            foldable = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        if let Some(sf) = node.downcast_ref::<ScalarFunctionExpr>() {
            match sf.fun().signature().volatility {
                datafusion_expr::Volatility::Immutable => {}
                datafusion_expr::Volatility::Stable if sf.args().is_empty() => {
                    foldable = false;
                    return Ok(TreeNodeRecursion::Stop);
                }
                datafusion_expr::Volatility::Stable => {}
                datafusion_expr::Volatility::Volatile => {
                    foldable = false;
                    return Ok(TreeNodeRecursion::Stop);
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    foldable
}

fn eval_constant_physical_scalar(expr: &Arc<dyn PhysicalExpr>) -> Option<ScalarValue> {
    if let Some(lit) = expr.downcast_ref::<Literal>() {
        return Some(lit.value().clone());
    }
    if !is_foldable_physical_expr(expr) {
        return None;
    }
    let options =
        datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1));
    let batch = datafusion::arrow::record_batch::RecordBatch::try_new_with_options(
        Arc::new(Schema::empty()),
        vec![],
        &options,
    )
    .ok()?;
    match expr.evaluate(&batch).ok()? {
        datafusion_expr::ColumnarValue::Scalar(s) => Some(s),
        datafusion_expr::ColumnarValue::Array(arr) if !arr.is_empty() => {
            ScalarValue::try_from_array(&arr, 0).ok()
        }
        _ => None,
    }
}

pub(crate) fn scalar_timestamp_to_wall_clock_ntz(
    scalar: &ScalarValue,
    unit: TimeUnit,
    session_timezone: &str,
) -> Option<ScalarValue> {
    use chrono::{DateTime, Offset, TimeZone};
    let instant: DateTime<chrono::Utc> = match (scalar, unit) {
        (ScalarValue::TimestampSecond(Some(v), Some(_)), TimeUnit::Second) => {
            DateTime::from_timestamp(*v, 0)?
        }
        (ScalarValue::TimestampMillisecond(Some(v), Some(_)), TimeUnit::Millisecond) => {
            DateTime::from_timestamp_millis(*v)?
        }
        (ScalarValue::TimestampMicrosecond(Some(v), Some(_)), TimeUnit::Microsecond) => {
            DateTime::from_timestamp_micros(*v)?
        }
        (ScalarValue::TimestampNanosecond(Some(v), Some(_)), TimeUnit::Nanosecond) => {
            DateTime::from_timestamp_nanos(*v)
        }
        _ => return None,
    };
    let tz_label = sail_common_datafusion::utils::datetime::arrow_timezone_label(session_timezone);
    let tz = tz_label
        .parse::<datafusion::arrow::array::timezone::Tz>()
        .ok()?;
    let utc = instant.naive_utc();
    let wall = utc.checked_add_offset(tz.offset_from_utc_datetime(&utc).fix())?;
    if tz.from_local_datetime(&wall).earliest()?.naive_utc() != utc {
        return None;
    }
    let wall_utc = wall.and_utc();
    let ticks = match unit {
        TimeUnit::Second => wall_utc.timestamp(),
        TimeUnit::Millisecond => wall_utc.timestamp_millis(),
        TimeUnit::Microsecond => wall_utc.timestamp_micros(),
        TimeUnit::Nanosecond => wall_utc.timestamp_nanos_opt()?,
    };
    Some(match unit {
        TimeUnit::Second => ScalarValue::TimestampSecond(Some(ticks), None),
        TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(Some(ticks), None),
        TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(Some(ticks), None),
        TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(Some(ticks), None),
    })
}

pub(crate) fn try_unwrap_ntz_cast_target(
    graph: &PlanGraph,
    cast_expr_id: ExpressionId,
) -> Option<(ExpressionId, TimeUnit, TimeUnit)> {
    let session_timezone = &graph.context().semantic.session_timezone;
    if subminute_offset_seconds(session_timezone).is_some() {
        return None;
    }
    let expr = graph.expression(cast_expr_id)?;
    let ExpressionKind::Cast(cast) = &expr.kind else {
        return None;
    };
    if cast.is_try || is_foldable_graph_expr(graph, cast.expression) {
        return None;
    }
    let target_dt =
        data_type_to_arrow(graph.symbols(), graph.data_types(), cast.target_type).ok()?;
    let DataType::Timestamp(target_unit, Some(_)) = target_dt else {
        return None;
    };
    let src_dt = graph_expression_arrow_type(graph, cast.expression)?;
    let DataType::Timestamp(src_unit, None) = src_dt else {
        return None;
    };
    Some((cast.expression, src_unit, target_unit))
}

#[expect(clippy::type_complexity)]
fn try_unwrap_ntz_comparison_pair(
    graph: &PlanGraph,
    cast_expr_id: ExpressionId,
    constant_phys: &Arc<dyn PhysicalExpr>,
    input_schema: &Arc<Schema>,
    multi_input: ColumnResolver<'_>,
    lambda_vars: &[(LambdaId, usize, Arc<Field>)],
    kernels: ExprBuildEnv<'_>,
) -> PlanBackendResult<Option<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)>> {
    let Some((inner_id, src_unit, target_unit)) = try_unwrap_ntz_cast_target(graph, cast_expr_id)
    else {
        return Ok(None);
    };
    let Some(const_scalar) = eval_constant_physical_scalar(constant_phys) else {
        return Ok(None);
    };
    let Some(wall_scalar) = scalar_timestamp_to_wall_clock_ntz(
        &const_scalar,
        target_unit,
        &graph.context().semantic.session_timezone,
    ) else {
        return Ok(None);
    };
    let inner_phys = build_physical_expression_inner(
        graph,
        inner_id,
        input_schema,
        multi_input,
        lambda_vars,
        kernels,
    )?;
    let value: Arc<dyn PhysicalExpr> = if src_unit == target_unit {
        inner_phys
    } else {
        Arc::new(CastExpr::new(
            inner_phys,
            DataType::Timestamp(target_unit, None),
            None,
        ))
    };
    Ok(Some((value, Arc::new(Literal::new(wall_scalar)))))
}

#[expect(clippy::type_complexity)]
fn try_unwrap_ntz_in_list(
    graph: &PlanGraph,
    cast_expr_id: ExpressionId,
    list_phys: &[Arc<dyn PhysicalExpr>],
    input_schema: &Arc<Schema>,
    multi_input: ColumnResolver<'_>,
    lambda_vars: &[(LambdaId, usize, Arc<Field>)],
    kernels: ExprBuildEnv<'_>,
) -> PlanBackendResult<Option<(Arc<dyn PhysicalExpr>, Vec<Arc<dyn PhysicalExpr>>)>> {
    if list_phys.is_empty() {
        return Ok(None);
    }
    let Some((inner_id, src_unit, target_unit)) = try_unwrap_ntz_cast_target(graph, cast_expr_id)
    else {
        return Ok(None);
    };
    let session_timezone = &graph.context().semantic.session_timezone;
    let mut walls = Vec::with_capacity(list_phys.len());
    for item in list_phys {
        let Some(const_scalar) = eval_constant_physical_scalar(item) else {
            return Ok(None);
        };
        let Some(wall_scalar) =
            scalar_timestamp_to_wall_clock_ntz(&const_scalar, target_unit, session_timezone)
        else {
            return Ok(None);
        };
        walls.push(Arc::new(Literal::new(wall_scalar)) as Arc<dyn PhysicalExpr>);
    }
    let inner_phys = build_physical_expression_inner(
        graph,
        inner_id,
        input_schema,
        multi_input,
        lambda_vars,
        kernels,
    )?;
    let value: Arc<dyn PhysicalExpr> = if src_unit == target_unit {
        inner_phys
    } else {
        Arc::new(CastExpr::new(
            inner_phys,
            DataType::Timestamp(target_unit, None),
            None,
        ))
    };
    Ok(Some((value, walls)))
}

fn contains_list_view(dt: &DataType) -> bool {
    match dt {
        DataType::ListView(_) | DataType::LargeListView(_) => true,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => contains_list_view(f.data_type()),
        DataType::Struct(fields) => fields.iter().any(|f| contains_list_view(f.data_type())),
        _ => false,
    }
}

fn normalize_list_view_recursive(dt: &DataType) -> DataType {
    match dt {
        DataType::ListView(f) => DataType::List(Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(normalize_list_view_recursive(f.data_type())),
        )),
        DataType::LargeListView(f) => DataType::LargeList(Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(normalize_list_view_recursive(f.data_type())),
        )),
        DataType::List(f) => DataType::List(Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(normalize_list_view_recursive(f.data_type())),
        )),
        DataType::LargeList(f) => DataType::LargeList(Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(normalize_list_view_recursive(f.data_type())),
        )),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(
            Arc::new(
                f.as_ref()
                    .clone()
                    .with_data_type(normalize_list_view_recursive(f.data_type())),
            ),
            *n,
        ),
        DataType::Map(f, sorted) => DataType::Map(
            Arc::new(
                f.as_ref()
                    .clone()
                    .with_data_type(normalize_list_view_recursive(f.data_type())),
            ),
            *sorted,
        ),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| {
                    Arc::new(
                        f.as_ref()
                            .clone()
                            .with_data_type(normalize_list_view_recursive(f.data_type())),
                    )
                })
                .collect(),
        ),
        other => other.clone(),
    }
}
