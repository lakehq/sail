// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::CastOptions;
use datafusion_common::ScalarValue;
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{
    BinaryExpr, CaseExpr, CastExpr, Column, IsNotNullExpr, IsNullExpr, LambdaVariable, LikeExpr,
    Literal, NegativeExpr, NotExpr, TryCastExpr, in_list,
};
use sail_plan_core::graph::{
    BinaryOperator, ColumnReference, Deferred, ExpressionId, ExpressionKind, LambdaId, PlanGraph,
    RelationSchema, UnaryOperator,
};

use crate::arrow::{data_type_to_arrow, field_to_arrow, require_symbol, typed_value_to_scalar};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::registry::{
    BoundFunctionImplementation, BoundFunctionLookup, FunctionKernels, ScalarFunctionKernelContext,
    parse_leased_udf_id,
};

#[derive(Clone, Copy)]
struct ExprBuildEnv<'a> {
    kernels: &'a dyn FunctionKernels,
    bound_functions: &'a dyn BoundFunctionLookup,
}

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
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    build_physical_expression_with_map(graph, id, input_schema, None, kernels, bound_functions)
}

#[derive(Clone, Copy)]
enum ColumnResolver<'a> {
    Unary,
    Multi(&'a MultiInputColumnMap<'a>),
    Resolved(&'a RelationSchema),
}

impl<'a> ColumnResolver<'a> {
    fn effective_schema(
        self,
        input_schema: &'a Arc<arrow_schema::Schema>,
    ) -> &'a Arc<arrow_schema::Schema> {
        match self {
            Self::Multi(m) => m.schema,
            Self::Unary | Self::Resolved(_) => input_schema,
        }
    }
}

/// Builds a DataFusion `PhysicalExpr` supporting both unary (`InputIndex(0)`) and binary join
/// (`InputIndex(0)` = left, `InputIndex(1)` = right) column references.
pub fn build_physical_expression_with_map(
    graph: &PlanGraph,
    id: ExpressionId,
    input_schema: &Arc<arrow_schema::Schema>,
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

fn build_physical_expression_inner(
    graph: &PlanGraph,
    id: ExpressionId,
    input_schema: &Arc<arrow_schema::Schema>,
    multi_input: ColumnResolver<'_>,
    lambda_vars: &[(LambdaId, usize, Arc<arrow_schema::Field>)],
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
                        arrow_schema::DataType::Duration(_) => {
                            let udf = datafusion_expr::ScalarUDF::from(
                                sail_function::scalar::datetime::negate_duration::NegateDuration::new(
                                ),
                            );
                            wrap_scalar_udf_call(udf, vec![child], schema.as_ref())
                        }
                        arrow_schema::DataType::Utf8
                        | arrow_schema::DataType::LargeUtf8
                        | arrow_schema::DataType::Utf8View => {
                            let casted: Arc<dyn PhysicalExpr> = if ansi_mode {
                                let options = CastOptions {
                                    safe: false,
                                    ..CastOptions::default()
                                };
                                Arc::new(CastExpr::new(
                                    child,
                                    arrow_schema::DataType::Float64,
                                    Some(options),
                                ))
                            } else {
                                Arc::new(TryCastExpr::new(child, arrow_schema::DataType::Float64))
                            };
                            let udf = datafusion_expr::ScalarUDF::from(
                                sail_function::scalar::math::negative::Negative::new(ansi_mode),
                            );
                            wrap_scalar_udf_call(udf, vec![casted], schema.as_ref())
                        }
                        arrow_schema::DataType::Float16
                        | arrow_schema::DataType::Float32
                        | arrow_schema::DataType::Float64 => Ok(Arc::new(NegativeExpr::new(child))),
                        _ => {
                            let udf = datafusion_expr::ScalarUDF::from(
                                sail_function::scalar::math::negative::Negative::new(ansi_mode),
                            );
                            wrap_scalar_udf_call(udf, vec![child], schema.as_ref())
                        }
                    }
                }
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
            let left = build_physical_expression_inner(
                graph,
                *left,
                input_schema,
                multi_input,
                lambda_vars,
                kernels,
            )?;
            let right = build_physical_expression_inner(
                graph,
                *right,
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
            if is_cmp
                && let (Ok(left_dt), Ok(right_dt)) = (
                    left.data_type(schema.as_ref()),
                    right.data_type(schema.as_ref()),
                )
            {
                if let (
                    arrow_schema::DataType::Struct(left_fields),
                    arrow_schema::DataType::Struct(right_fields),
                ) = (&left_dt, &right_dt)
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
                        arrow_schema::DataType::Decimal32(_, _)
                            | arrow_schema::DataType::Decimal64(_, _)
                            | arrow_schema::DataType::Decimal128(_, _)
                            | arrow_schema::DataType::Decimal256(_, _)
                    )
                    && matches!(
                        &right_dt,
                        arrow_schema::DataType::Decimal32(_, _)
                            | arrow_schema::DataType::Decimal64(_, _)
                            | arrow_schema::DataType::Decimal128(_, _)
                            | arrow_schema::DataType::Decimal256(_, _)
                    )
                {
                    let target_dt = match (&left_dt, &right_dt) {
                        (arrow_schema::DataType::Decimal256(p, s), _)
                        | (_, arrow_schema::DataType::Decimal256(p, s)) => {
                            arrow_schema::DataType::Decimal256(*p, *s)
                        }
                        (arrow_schema::DataType::Decimal128(p, s), _)
                        | (_, arrow_schema::DataType::Decimal128(p, s)) => {
                            arrow_schema::DataType::Decimal128(*p, *s)
                        }
                        (arrow_schema::DataType::Decimal64(p, s), _)
                        | (_, arrow_schema::DataType::Decimal64(p, s)) => {
                            arrow_schema::DataType::Decimal64(*p, *s)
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
            let target_field = arrow_schema::Field::new(target_name, target_type, true);
            let source_interval_meta = graph
                .expression(cast.expression)
                .and_then(|e| match &e.field {
                    Deferred::Ready(f) => f.metadata.entries.iter().find_map(|entry| {
                        let key = graph.symbols().get(entry.key)?;
                        if key == sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY {
                            graph.symbols().get(entry.value).map(str::to_owned)
                        } else {
                            None
                        }
                    }),
                    Deferred::Pending(_) => None,
                })
                .or_else(|| {
                    child.return_field(schema.as_ref()).ok().and_then(|f| {
                        f.metadata()
                            .get(sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY)
                            .cloned()
                    })
                });
            build_physical_cast_with_interval_meta(
                child,
                &target_field,
                cast.is_try,
                graph.context().semantic.ansi_mode,
                &graph.context().semantic.session_timezone,
                schema.as_ref(),
                source_interval_meta,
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
            let else_expr = case
                .else_expr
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
            Ok(Arc::new(CaseExpr::try_new(operand, when_then, else_expr)?))
        }
        ExpressionKind::InList(in_list_expr) => {
            let expr = build_physical_expression_inner(
                graph,
                in_list_expr.expression,
                input_schema,
                multi_input,
                lambda_vars,
                kernels,
            )?;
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
            let udf = datafusion::functions::core::get_field();
            let schema = multi_input.effective_schema(input_schema);
            let child_field = child.return_field(schema.as_ref())?;
            let name_expr: Arc<dyn PhysicalExpr> =
                Arc::new(Literal::new(ScalarValue::Utf8(Some(field_name))));
            let name_field = Arc::new(arrow_schema::Field::new(
                "name",
                arrow_schema::DataType::Utf8,
                false,
            ));
            let is_nullable = child_field.is_nullable() || return_field.is_nullable();
            Ok(Arc::new(
                datafusion_physical_expr::ScalarFunctionExpr::new(
                    "get_field",
                    udf,
                    vec![child, name_expr],
                    return_field,
                    Arc::new(datafusion::config::ConfigOptions::default()),
                )
                .with_nullable(is_nullable),
            ))
            .map(|e| {
                let _ = name_field;
                e as Arc<dyn PhysicalExpr>
            })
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
                arrow_schema::DataType::Struct(_) => {
                    let field_lit: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(
                        ScalarValue::Utf8(Some(return_field.name().clone())),
                    ));
                    Ok(Arc::new(datafusion_physical_expr::ScalarFunctionExpr::new(
                        "get_field",
                        datafusion::functions::core::get_field(),
                        vec![child_phys, field_lit],
                        return_field,
                        Arc::new(datafusion::config::ConfigOptions::default()),
                    )))
                }
                arrow_schema::DataType::Map(_, _) => {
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
                arrow_schema::DataType::List(item)
                | arrow_schema::DataType::LargeList(item)
                | arrow_schema::DataType::FixedSizeList(item, _)
                    if matches!(item.data_type(), arrow_schema::DataType::Struct(_))
                        && matches!(
                            ext_phys.downcast_ref::<Literal>().map(|l| l.value()),
                            Some(
                                ScalarValue::Utf8(Some(_))
                                    | ScalarValue::LargeUtf8(Some(_))
                                    | ScalarValue::Utf8View(Some(_))
                            )
                        ) =>
                {
                    let udf = Arc::new(datafusion_expr::ScalarUDF::from(
                        sail_function::scalar::r#struct::array_struct_field::ArrayStructField::new(
                        ),
                    ));
                    let field_lit: Arc<dyn PhysicalExpr> =
                        if let arrow_schema::DataType::Struct(fields) = item.data_type()
                            && let Some(lit) = ext_phys.downcast_ref::<Literal>()
                            && let ScalarValue::Utf8(Some(req_name)) = lit.value()
                            && let Some(matched) = fields.iter().find(|f| {
                                f.name() == req_name
                                    || (!graph.context().semantic.case_sensitive
                                        && f.name().eq_ignore_ascii_case(req_name))
                            })
                        {
                            Arc::new(Literal::new(ScalarValue::Utf8(Some(
                                matched.name().clone(),
                            ))))
                        } else {
                            ext_phys
                        };
                    Ok(Arc::new(datafusion_physical_expr::ScalarFunctionExpr::new(
                        "array_struct_field",
                        udf,
                        vec![child_phys, field_lit],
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
                    let array_elem_return_field = match &child_dt {
                        arrow_schema::DataType::List(item)
                        | arrow_schema::DataType::LargeList(item)
                        | arrow_schema::DataType::FixedSizeList(item, _) => Arc::new(
                            return_field
                                .as_ref()
                                .clone()
                                .with_data_type(item.data_type().clone()),
                        ),
                        _ => return_field,
                    };
                    Ok(Arc::new(datafusion_physical_expr::ScalarFunctionExpr::new(
                        "array_element",
                        datafusion::functions_nested::extract::array_element_udf(),
                        vec![child_phys, one_based],
                        array_elem_return_field,
                        Arc::new(datafusion::config::ConfigOptions::default()),
                    )))
                }
            }
        }
        ExpressionKind::UpdateFields(update) => {
            let struct_phys = build_physical_expression_inner(
                graph,
                update.struct_expr,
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
            let Some(value_expr) = update.value_expr else {
                let udf = Arc::new(datafusion_expr::ScalarUDF::from(
                    sail_function::scalar::r#struct::drop_struct_field::DropStructField::new(
                        field_names,
                    ),
                ));
                return Ok(Arc::new(datafusion_physical_expr::ScalarFunctionExpr::new(
                    "drop_struct_field",
                    udf,
                    vec![struct_phys],
                    return_field,
                    Arc::new(datafusion::config::ConfigOptions::default()),
                )));
            };
            let value_phys = build_physical_expression_inner(
                graph,
                value_expr,
                input_schema,
                multi_input,
                lambda_vars,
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
            if !matches!(
                definition.kind,
                sail_plan_core::graph::FunctionKind::Scalar
                    | sail_plan_core::graph::FunctionKind::Generator
            ) {
                return Err(PlanBackendError::Admission(format!(
                    "expected scalar or generator function kind, got {:?}",
                    definition.kind
                )));
            }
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
                let arrow_field =
                    field_to_arrow(graph.symbols(), graph.data_types(), argument_field)?;
                let alias = argument
                    .name
                    .map(|sym| require_symbol(graph.symbols(), sym))
                    .transpose()?;
                argument_names.push(alias.clone().unwrap_or_else(|| arrow_field.name().clone()));
                argument_aliases.push(alias);
                argument_fields.push(Arc::new(arrow_field));
                let lambda_params = match &argument_node.kind {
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
                argument_lambdas.push(lambda_params);
                let constant = match &argument_node.kind {
                    ExpressionKind::Literal(tv) => Some(typed_value_to_scalar(graph, *tv)?),
                    _ if matches!(argument_node.properties, Deferred::Ready(p) if p.constant) => {
                        eval_constant_physical_expr(&argument_expressions[arg_idx])
                    }
                    _ => None,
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
                policy_options: crate::registry::FunctionPolicyOptions::from_semantic(
                    &graph.context().semantic,
                ),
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
            let mut extended_fields: Vec<Arc<arrow_schema::Field>> =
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
                        Arc::new(arrow_schema::Field::new(
                            name,
                            arrow_schema::DataType::Null,
                            true,
                        ))
                    }
                };
                let slot_idx = base_len + idx;
                extended_fields.push(Arc::clone(&param_field));
                next_lambda_vars.push((param.id, slot_idx, param_field));
            }
            let extended_schema = Arc::new(arrow_schema::Schema::new_with_metadata(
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
        ExpressionKind::Case(case) => {
            let operand = match case.operand {
                Some(op) => {
                    let Some(built) = build_datafusion_filter_expression(
                        graph,
                        op,
                        source_schema,
                        source_relation_schema,
                    )?
                    else {
                        return Ok(None);
                    };
                    Some(Box::new(built))
                }
                None => None,
            };
            let mut when_then = Vec::with_capacity(case.when_then.len());
            for &(w, t) in &case.when_then {
                let Some(w_expr) = build_datafusion_filter_expression(
                    graph,
                    w,
                    source_schema,
                    source_relation_schema,
                )?
                else {
                    return Ok(None);
                };
                let Some(t_expr) = build_datafusion_filter_expression(
                    graph,
                    t,
                    source_schema,
                    source_relation_schema,
                )?
                else {
                    return Ok(None);
                };
                when_then.push((Box::new(w_expr), Box::new(t_expr)));
            }
            let else_expr = match case.else_expr {
                Some(e) => {
                    let Some(built) = build_datafusion_filter_expression(
                        graph,
                        e,
                        source_schema,
                        source_relation_schema,
                    )?
                    else {
                        return Ok(None);
                    };
                    Some(Box::new(built))
                }
                None => None,
            };
            Ok(Some(datafusion_expr::Expr::Case(
                datafusion_expr::Case::new(operand, when_then, else_expr),
            )))
        }
        ExpressionKind::Like(like) => {
            let Some(expr) = build_datafusion_filter_expression(
                graph,
                like.expression,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            let Some(pattern) = build_datafusion_filter_expression(
                graph,
                like.pattern,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            Ok(Some(datafusion_expr::Expr::Like(
                datafusion_expr::Like::new(
                    like.negated,
                    Box::new(expr),
                    Box::new(pattern),
                    None,
                    like.case_insensitive,
                ),
            )))
        }
        ExpressionKind::GetStructField(get) => {
            let Some(child) = build_datafusion_filter_expression(
                graph,
                get.expression,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            let field_name = require_symbol(graph.symbols(), get.field_name)?;
            Ok(Some(
                datafusion::functions::core::get_field()
                    .call(vec![child, datafusion_expr::lit(field_name)]),
            ))
        }
        _ => Ok(None),
    }
}

/// Lowers any bound `PlanGraph` expression (including scalar functions, casts, and struct ops)
/// to a `datafusion_expr::Expr` by first building its `PhysicalExpr` via `FunctionKernels` and
/// translating the resulting expression tree.
pub fn build_datafusion_expression(
    graph: &PlanGraph,
    id: ExpressionId,
    input_schema: &Arc<arrow_schema::Schema>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Option<datafusion_expr::Expr>> {
    build_datafusion_expression_for_schema(graph, id, input_schema, None, kernels, bound_functions)
}

pub fn build_datafusion_expression_for_schema(
    graph: &PlanGraph,
    id: ExpressionId,
    input_schema: &Arc<arrow_schema::Schema>,
    relation_schema: Option<&RelationSchema>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Option<datafusion_expr::Expr>> {
    let resolver = match relation_schema {
        Some(rs) => ColumnResolver::Resolved(rs),
        None => ColumnResolver::Unary,
    };
    let env = ExprBuildEnv {
        kernels,
        bound_functions,
    };
    let physical = build_physical_expression_inner(graph, id, input_schema, resolver, &[], env)?;
    Ok(physical_expr_to_datafusion_expr(&physical))
}

fn physical_expr_to_datafusion_expr(expr: &Arc<dyn PhysicalExpr>) -> Option<datafusion_expr::Expr> {
    if let Some(lit) = expr.downcast_ref::<Literal>() {
        return Some(datafusion_expr::Expr::Literal(lit.value().clone(), None));
    }
    if let Some(col) = expr.downcast_ref::<Column>() {
        return Some(datafusion_expr::Expr::Column(
            datafusion_common::Column::new_unqualified(col.name()),
        ));
    }
    if let Some(sf) = expr.downcast_ref::<datafusion_physical_expr::ScalarFunctionExpr>() {
        let args = sf
            .args()
            .iter()
            .map(physical_expr_to_datafusion_expr)
            .collect::<Option<Vec<_>>>()?;
        return Some(datafusion_expr::Expr::ScalarFunction(
            datafusion_expr::expr::ScalarFunction::new_udf(Arc::new(sf.fun().clone()), args),
        ));
    }
    if let Some(bin) = expr.downcast_ref::<BinaryExpr>() {
        let left = physical_expr_to_datafusion_expr(bin.left())?;
        let right = physical_expr_to_datafusion_expr(bin.right())?;
        return Some(datafusion_expr::Expr::BinaryExpr(
            datafusion_expr::BinaryExpr::new(Box::new(left), *bin.op(), Box::new(right)),
        ));
    }
    if let Some(cast) = expr.downcast_ref::<CastExpr>() {
        let inner = physical_expr_to_datafusion_expr(cast.expr())?;
        return Some(datafusion_expr::Expr::Cast(datafusion_expr::Cast::new(
            Box::new(inner),
            cast.cast_type().clone(),
        )));
    }
    if let Some(cast) = expr.downcast_ref::<TryCastExpr>() {
        let inner = physical_expr_to_datafusion_expr(cast.expr())?;
        return Some(datafusion_expr::Expr::TryCast(
            datafusion_expr::TryCast::new(Box::new(inner), cast.cast_type().clone()),
        ));
    }
    if let Some(not) = expr.downcast_ref::<NotExpr>() {
        let inner = physical_expr_to_datafusion_expr(not.arg())?;
        return Some(datafusion_expr::Expr::Not(Box::new(inner)));
    }
    if let Some(neg) = expr.downcast_ref::<NegativeExpr>() {
        let inner = physical_expr_to_datafusion_expr(neg.arg())?;
        return Some(datafusion_expr::Expr::Negative(Box::new(inner)));
    }
    if let Some(is_null) = expr.downcast_ref::<IsNullExpr>() {
        let inner = physical_expr_to_datafusion_expr(is_null.arg())?;
        return Some(datafusion_expr::Expr::IsNull(Box::new(inner)));
    }
    if let Some(is_not_null) = expr.downcast_ref::<IsNotNullExpr>() {
        let inner = physical_expr_to_datafusion_expr(is_not_null.arg())?;
        return Some(datafusion_expr::Expr::IsNotNull(Box::new(inner)));
    }
    if let Some(case) = expr.downcast_ref::<CaseExpr>() {
        let operand = match case.expr() {
            Some(op) => Some(Box::new(physical_expr_to_datafusion_expr(op)?)),
            None => None,
        };
        let when_then = case
            .when_then_expr()
            .iter()
            .map(|(w, t)| {
                Some((
                    Box::new(physical_expr_to_datafusion_expr(w)?),
                    Box::new(physical_expr_to_datafusion_expr(t)?),
                ))
            })
            .collect::<Option<Vec<_>>>()?;
        let else_expr = match case.else_expr() {
            Some(e) => Some(Box::new(physical_expr_to_datafusion_expr(e)?)),
            None => None,
        };
        return Some(datafusion_expr::Expr::Case(datafusion_expr::Case::new(
            operand, when_then, else_expr,
        )));
    }
    if let Some(like) = expr.downcast_ref::<LikeExpr>() {
        let inner = physical_expr_to_datafusion_expr(like.expr())?;
        let pattern = physical_expr_to_datafusion_expr(like.pattern())?;
        return Some(datafusion_expr::Expr::Like(datafusion_expr::Like::new(
            like.negated(),
            Box::new(inner),
            Box::new(pattern),
            None,
            like.case_insensitive(),
        )));
    }
    if let Some(in_list_expr) =
        expr.downcast_ref::<datafusion_physical_expr::expressions::InListExpr>()
    {
        let inner = physical_expr_to_datafusion_expr(in_list_expr.expr())?;
        let list = in_list_expr
            .list()
            .iter()
            .map(physical_expr_to_datafusion_expr)
            .collect::<Option<Vec<_>>>()?;
        return Some(datafusion_expr::Expr::InList(
            datafusion_expr::expr::InList::new(Box::new(inner), list, in_list_expr.negated()),
        ));
    }
    if let Some(hof) = expr.downcast_ref::<datafusion_physical_expr::HigherOrderFunctionExpr>() {
        let args = hof
            .args()
            .iter()
            .map(physical_expr_to_datafusion_expr)
            .collect::<Option<Vec<_>>>()?;
        return Some(datafusion_expr::Expr::HigherOrderFunction(
            datafusion_expr::expr::HigherOrderFunction::new(Arc::new(hof.fun().clone()), args),
        ));
    }
    if let Some(lambda) = expr.downcast_ref::<datafusion_physical_expr::expressions::LambdaExpr>() {
        let body = physical_expr_to_datafusion_expr(lambda.body())?;
        return Some(datafusion_expr::Expr::Lambda(
            datafusion_expr::expr::Lambda::new(lambda.params().to_vec(), body),
        ));
    }
    if let Some(var) = expr.downcast_ref::<LambdaVariable>() {
        return Some(datafusion_expr::Expr::LambdaVariable(
            datafusion_expr::expr::LambdaVariable::new(
                var.field().name().clone(),
                Some(Arc::clone(var.field())),
            ),
        ));
    }
    None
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

fn build_positional_struct_rename_type(
    from: &arrow_schema::DataType,
    to: &arrow_schema::DataType,
) -> arrow_schema::DataType {
    if sail_common_datafusion::variant::is_marked_variant_storage_type(from)
        && sail_common_datafusion::variant::is_marked_variant_storage_type(to)
    {
        return from.clone();
    }
    match (from, to) {
        (
            arrow_schema::DataType::Struct(src_fields),
            arrow_schema::DataType::Struct(tgt_fields),
        ) if src_fields.len() == tgt_fields.len() => {
            let fields: arrow_schema::Fields = src_fields
                .iter()
                .zip(tgt_fields.iter())
                .map(|(src, tgt)| {
                    Arc::new(
                        arrow_schema::Field::new(
                            tgt.name(),
                            build_positional_struct_rename_type(src.data_type(), tgt.data_type()),
                            src.is_nullable(),
                        )
                        .with_metadata(src.metadata().clone()),
                    )
                })
                .collect();
            arrow_schema::DataType::Struct(fields)
        }
        (arrow_schema::DataType::List(src), arrow_schema::DataType::List(tgt)) => {
            arrow_schema::DataType::List(Arc::new(
                arrow_schema::Field::new(
                    tgt.name(),
                    build_positional_struct_rename_type(src.data_type(), tgt.data_type()),
                    src.is_nullable(),
                )
                .with_metadata(src.metadata().clone()),
            ))
        }
        (arrow_schema::DataType::LargeList(src), arrow_schema::DataType::LargeList(tgt)) => {
            arrow_schema::DataType::LargeList(Arc::new(
                arrow_schema::Field::new(
                    tgt.name(),
                    build_positional_struct_rename_type(src.data_type(), tgt.data_type()),
                    src.is_nullable(),
                )
                .with_metadata(src.metadata().clone()),
            ))
        }
        (
            arrow_schema::DataType::FixedSizeList(src, sa),
            arrow_schema::DataType::FixedSizeList(tgt, _),
        ) => arrow_schema::DataType::FixedSizeList(
            Arc::new(
                arrow_schema::Field::new(
                    tgt.name(),
                    build_positional_struct_rename_type(src.data_type(), tgt.data_type()),
                    src.is_nullable(),
                )
                .with_metadata(src.metadata().clone()),
            ),
            *sa,
        ),
        (arrow_schema::DataType::Map(src, sorted), arrow_schema::DataType::Map(tgt, _)) => {
            arrow_schema::DataType::Map(
                Arc::new(
                    arrow_schema::Field::new(
                        tgt.name(),
                        build_positional_struct_rename_type(src.data_type(), tgt.data_type()),
                        src.is_nullable(),
                    )
                    .with_metadata(src.metadata().clone()),
                ),
                *sorted,
            )
        }
        _ => from.clone(),
    }
}

fn wrap_scalar_udf_call(
    udf: datafusion_expr::ScalarUDF,
    args: Vec<Arc<dyn PhysicalExpr>>,
    schema: &arrow_schema::Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let arg_fields: Vec<Arc<arrow_schema::Field>> = args
        .iter()
        .map(|arg| arg.return_field(schema))
        .collect::<datafusion_common::Result<Vec<_>>>()?;
    let scalar_args: Vec<Option<ScalarValue>> = args
        .iter()
        .map(|arg| arg.downcast_ref::<Literal>().map(|lit| lit.value().clone()))
        .collect();
    let scalar_refs: Vec<Option<&ScalarValue>> = scalar_args.iter().map(|s| s.as_ref()).collect();
    let return_field = udf.return_field_from_args(datafusion_expr::ReturnFieldArgs {
        arg_fields: &arg_fields,
        scalar_arguments: &scalar_refs,
    })?;
    let name = udf.name().to_string();
    Ok(Arc::new(datafusion_physical_expr::ScalarFunctionExpr::new(
        &name,
        Arc::new(udf),
        args,
        return_field,
        Arc::new(datafusion_common::config::ConfigOptions::default()),
    )))
}

fn eval_constant_physical_expr(expr: &Arc<dyn PhysicalExpr>) -> Option<ScalarValue> {
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let batch = arrow::record_batch::RecordBatch::try_new_with_options(
        empty_schema,
        Vec::new(),
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)),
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

fn is_scalar_pandas_iter_udf(expr: &Arc<dyn PhysicalExpr>) -> bool {
    if let Some(sf) = expr.downcast_ref::<datafusion_physical_expr::ScalarFunctionExpr>()
        && let Some(py) = sf
            .fun()
            .inner()
            .downcast_ref::<sail_python_udf::udf::pyspark_udf::PySparkUDF>()
    {
        return py.kind() == sail_python_udf::udf::pyspark_udf::PySparkUdfKind::ScalarPandasIter;
    }
    false
}

pub(crate) fn contains_scalar_pandas_iter_udf(expr: &Arc<dyn PhysicalExpr>) -> bool {
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    let mut found = false;
    let _ = expr.apply(|node| {
        if is_scalar_pandas_iter_udf(node) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

pub(crate) fn contains_async_udf(expr: &Arc<dyn PhysicalExpr>) -> bool {
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    let mut found = false;
    let _ = expr.apply(|node| {
        if let Some(sf) = node.downcast_ref::<datafusion_physical_expr::ScalarFunctionExpr>()
            && sf.fun().as_async().is_some()
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

pub(crate) type ExtractedAsyncExprs = (
    Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    Vec<Arc<dyn PhysicalExpr>>,
);

struct PendingScalarIterUdf {
    udf_name: String,
    payload: Vec<u8>,
    output_type: arrow_schema::DataType,
    udf_cfg: Arc<sail_python_udf::config::PySparkUdfConfig>,
    args: Vec<Arc<dyn PhysicalExpr>>,
    col_name: String,
}

/// Extracts scalar iterator Python UDFs (`MapPartitionsExec`) and async scalar UDF calls
/// (`AsyncFuncExec`) into stages below the current operator, rewriting references in `exprs`
/// to the appended columns.
pub(crate) fn extract_async_exprs(
    mut input: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    mut exprs: Vec<Arc<dyn PhysicalExpr>>,
) -> PlanBackendResult<ExtractedAsyncExprs> {
    use datafusion::physical_plan::async_func::AsyncFuncExec;
    use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
    use datafusion_common::tree_node::{Transformed, TreeNode};
    use datafusion_physical_expr::async_scalar_function::AsyncFuncExpr;

    // 1. Extract ScalarPandasIter UDFs into MapPartitionsExec(PySparkScalarPandasIterUDF).
    if exprs.iter().any(contains_scalar_pandas_iter_udf) {
        for round in 0..8 {
            let mut extracted = false;
            for expr in &mut exprs {
                let mut pending: Option<PendingScalarIterUdf> = None;
                let current_schema = input.schema();
                let base_len = current_schema.fields().len();
                let transformed = Arc::clone(expr).transform_up(|node| {
                    if pending.is_none()
                        && let Some(sf) =
                            node.downcast_ref::<datafusion_physical_expr::ScalarFunctionExpr>()
                        && let Some(py) =
                            sf.fun()
                                .inner()
                                .downcast_ref::<sail_python_udf::udf::pyspark_udf::PySparkUDF>()
                        && py.kind()
                            == sail_python_udf::udf::pyspark_udf::PySparkUdfKind::ScalarPandasIter
                        && !sf.args().iter().any(contains_scalar_pandas_iter_udf)
                    {
                        let col_idx = base_len;
                        let col_name = format!("__sail_iter_{round}_{col_idx}");
                        pending = Some(PendingScalarIterUdf {
                            udf_name: sf.fun().name().to_string(),
                            payload: py.payload().to_vec(),
                            output_type: py.output_type().clone(),
                            udf_cfg: Arc::clone(py.config()),
                            args: sf.args().to_vec(),
                            col_name: col_name.clone(),
                        });
                        return Ok(Transformed::yes(
                            Arc::new(Column::new(&col_name, col_idx)) as Arc<dyn PhysicalExpr>
                        ));
                    }
                    Ok(Transformed::no(node))
                })?;
                if let Some(PendingScalarIterUdf {
                    udf_name,
                    payload,
                    output_type,
                    udf_cfg,
                    args,
                    col_name,
                }) = pending
                {
                    *expr = transformed.data;
                    let mut proj_exprs: Vec<ProjectionExpr> = current_schema
                        .fields()
                        .iter()
                        .enumerate()
                        .map(|(i, f)| {
                            ProjectionExpr::new(
                                Arc::new(Column::new(f.name(), i)),
                                f.name().clone(),
                            )
                        })
                        .collect();
                    for (arg_i, arg_expr) in args.into_iter().enumerate() {
                        proj_exprs.push(ProjectionExpr::new(
                            arg_expr,
                            format!("__sail_iter_arg_{round}_{arg_i}"),
                        ));
                    }
                    let projected: Arc<dyn datafusion::physical_plan::ExecutionPlan> =
                        Arc::new(ProjectionExec::try_new(proj_exprs, Arc::clone(&input))?);
                    let mut out_fields: Vec<Arc<arrow_schema::Field>> =
                        current_schema.fields().iter().cloned().collect();
                    out_fields.push(Arc::new(arrow_schema::Field::new(
                        col_name,
                        output_type,
                        true,
                    )));
                    let out_schema = Arc::new(arrow_schema::Schema::new_with_metadata(
                        out_fields,
                        current_schema.metadata().clone(),
                    ));
                    let stream_udf =
                        sail_python_udf::udf::pyspark_scalar_iter_udf::PySparkScalarPandasIterUDF::try_new(
                            udf_name,
                            payload,
                            Arc::clone(&out_schema),
                            udf_cfg,
                        )?;
                    input = Arc::new(sail_physical_plan::map_partitions::MapPartitionsExec::new(
                        projected,
                        Arc::new(stream_udf),
                        out_schema,
                    ));
                    extracted = true;
                }
            }
            if !extracted {
                break;
            }
        }
    }

    if !exprs.iter().any(contains_async_udf) {
        return Ok((input, exprs));
    }
    for expr in &exprs {
        expr.apply(|node| {
            if let Some(sf) = node.downcast_ref::<datafusion_physical_expr::ScalarFunctionExpr>()
                && sf.fun().as_async().is_some()
                && sf.args().iter().any(contains_async_udf)
            {
                return datafusion_common::plan_err!(
                    "Async calls cannot be nested inside another async call; materialize the inner result in a table before evaluating the outer call"
                );
            }
            Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
        })?;
    }
    for round in 0..8 {
        let current_schema = input.schema();
        let base_len = current_schema.fields().len();
        let mut async_exprs: Vec<Arc<AsyncFuncExpr>> = Vec::new();
        for expr in &mut exprs {
            let transformed = Arc::clone(expr).transform_up(|node| {
                if let Some(sf) =
                    node.downcast_ref::<datafusion_physical_expr::ScalarFunctionExpr>()
                    && sf.fun().as_async().is_some()
                    && !sf.args().iter().any(contains_async_udf)
                {
                    let col_idx = base_len + async_exprs.len();
                    let col_name = format!("__sail_async_{round}_{}", async_exprs.len());
                    let async_expr =
                        AsyncFuncExpr::try_new(col_name.clone(), node, current_schema.as_ref())?;
                    async_exprs.push(Arc::new(async_expr));
                    return Ok(Transformed::yes(
                        Arc::new(Column::new(&col_name, col_idx)) as Arc<dyn PhysicalExpr>
                    ));
                }
                Ok(Transformed::no(node))
            })?;
            *expr = transformed.data;
        }
        if async_exprs.is_empty() {
            break;
        }
        input = Arc::new(AsyncFuncExec::try_new(async_exprs, input)?);
    }
    Ok((input, exprs))
}

fn zero_scalar_for_type(dt: &arrow_schema::DataType) -> Option<ScalarValue> {
    match dt {
        arrow_schema::DataType::Decimal128(p, s) => Some(ScalarValue::Decimal128(Some(0), *p, *s)),
        arrow_schema::DataType::Decimal256(p, s) => Some(ScalarValue::Decimal256(
            Some(arrow::datatypes::i256::ZERO),
            *p,
            *s,
        )),
        _ => ScalarValue::new_zero(dt).ok(),
    }
}

fn is_fixed_zero_offset_tz(timezone: &str) -> bool {
    matches!(
        timezone,
        "UTC"
            | "GMT"
            | "Z"
            | "+00:00"
            | "-00:00"
            | "+00:00:00"
            | "-00:00:00"
            | "Etc/UTC"
            | "Etc/GMT"
            | "Etc/GMT+0"
            | "Etc/GMT-0"
            | "Etc/GMT0"
            | "Etc/Universal"
            | "Etc/Zulu"
            | "Etc/UCT"
            | "UCT"
            | "Universal"
            | "Zulu"
            | "GMT+0"
            | "GMT-0"
            | "GMT0"
            | "UTC+0"
            | "UTC-0"
            | "UTC0"
    )
}

fn cast_timestamp_ntz_to_ltz_physical(
    child: Arc<dyn PhysicalExpr>,
    session_timezone: &str,
    target_unit: arrow_schema::TimeUnit,
    target_tz: &Arc<str>,
    is_try: bool,
    schema: &arrow_schema::Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let ntz_micros: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
        child,
        arrow_schema::DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
        None,
    ));
    let label: Arc<str> = Arc::from(
        sail_common_datafusion::utils::datetime::arrow_timezone_label(session_timezone).as_ref(),
    );
    let instant: Arc<dyn PhysicalExpr> = if is_fixed_zero_offset_tz(session_timezone) {
        let micros: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
            ntz_micros,
            arrow_schema::DataType::Int64,
            None,
        ));
        Arc::new(CastExpr::new(
            micros,
            arrow_schema::DataType::Timestamp(
                arrow_schema::TimeUnit::Microsecond,
                Some(Arc::clone(target_tz)),
            ),
            None,
        ))
    } else {
        let udf = datafusion_expr::ScalarUDF::from(
            sail_function::scalar::datetime::convert_tz::ConvertTz::cast(is_try)
                .with_output_timezone(Some(Arc::clone(&label))),
        );
        let tz_lit: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Utf8(Some(
            session_timezone.to_string(),
        ))));
        let utc_lit: Arc<dyn PhysicalExpr> =
            Arc::new(Literal::new(ScalarValue::Utf8(Some("UTC".to_string()))));
        wrap_scalar_udf_call(udf, vec![tz_lit, utc_lit, ntz_micros], schema)?
    };
    let target_dt = arrow_schema::DataType::Timestamp(target_unit, Some(Arc::clone(target_tz)));
    if instant.data_type(schema).ok().as_ref() != Some(&target_dt) {
        Ok(Arc::new(CastExpr::new(instant, target_dt, None)))
    } else {
        Ok(instant)
    }
}

fn cast_timestamp_ltz_to_ntz_physical(
    child: Arc<dyn PhysicalExpr>,
    session_timezone: &str,
    target_unit: arrow_schema::TimeUnit,
    is_try: bool,
    schema: &arrow_schema::Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let utc: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
        child,
        arrow_schema::DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
        None,
    ));
    let local: Arc<dyn PhysicalExpr> = if is_fixed_zero_offset_tz(session_timezone) {
        utc
    } else {
        let udf = datafusion_expr::ScalarUDF::from(
            sail_function::scalar::datetime::convert_tz::ConvertTz::cast(is_try),
        );
        let utc_lit: Arc<dyn PhysicalExpr> =
            Arc::new(Literal::new(ScalarValue::Utf8(Some("UTC".to_string()))));
        let tz_lit: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Utf8(Some(
            session_timezone.to_string(),
        ))));
        wrap_scalar_udf_call(udf, vec![utc_lit, tz_lit, utc], schema)?
    };
    let target_dt = arrow_schema::DataType::Timestamp(target_unit, None);
    if local.data_type(schema).ok().as_ref() != Some(&target_dt) {
        Ok(Arc::new(CastExpr::new(local, target_dt, None)))
    } else {
        Ok(local)
    }
}

/// Builds a Spark-compatible physical cast, handling Variant extraction, UUID conversions,
/// temporal/string/decimal conversions, and positional struct field renaming.
pub fn build_physical_cast(
    child: Arc<dyn PhysicalExpr>,
    target_field: &arrow_schema::Field,
    is_try: bool,
    ansi_mode: bool,
    session_timezone: &str,
    schema: &arrow_schema::Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    build_physical_cast_with_interval_meta(
        child,
        target_field,
        is_try,
        ansi_mode,
        session_timezone,
        schema,
        None,
    )
}

fn build_physical_cast_with_interval_meta(
    child: Arc<dyn PhysicalExpr>,
    target_field: &arrow_schema::Field,
    is_try: bool,
    ansi_mode: bool,
    session_timezone: &str,
    schema: &arrow_schema::Schema,
    source_interval_meta: Option<String>,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let target_type = target_field.data_type().clone();
    if let Ok(source_field) = child.return_field(schema) {
        let source_is_variant =
            sail_common_datafusion::variant::is_variant_storage_field(source_field.as_ref());
        let target_is_variant =
            sail_common_datafusion::variant::is_variant_storage_field(target_field);
        if source_is_variant && target_is_variant {
            return Ok(child);
        }
        if target_is_variant {
            let udf = datafusion_expr::ScalarUDF::new_from_impl(
                sail_function::scalar::variant::cast_to_variant::CastToVariant::new(),
            );
            return wrap_scalar_udf_call(udf, vec![child], schema);
        }
        if source_is_variant {
            let tz: Arc<str> = Arc::from(
                sail_common_datafusion::utils::datetime::resolve_spark_timezone(session_timezone)
                    .as_ref(),
            );
            return wrap_variant_cast(child, &target_type, is_try, tz, schema);
        }
        let target_ref = Arc::new(target_field.clone());
        if sail_common_datafusion::uuid::contains_uuid(source_field.as_ref())
            || sail_common_datafusion::uuid::contains_uuid(target_ref.as_ref())
        {
            let source_type = source_field.data_type().clone();
            let unique_target = unique_struct_field_names(&target_type);
            let renamed_type = build_positional_struct_rename_type(&source_type, &unique_target);
            let prepare_for_cast = unique_target != target_type && renamed_type != unique_target;
            let mut expr = if renamed_type != source_type || prepare_for_cast {
                wrap_struct_rename_with_prepare(child, renamed_type, prepare_for_cast, schema)?
            } else {
                child
            };
            let unique_target_field =
                Arc::new(target_field.clone().with_data_type(unique_target.clone()));
            let uuid_safe = is_try || !ansi_mode;
            expr = wrap_uuid_cast(expr, Arc::clone(&unique_target_field), uuid_safe, schema)?;
            if expr.data_type(schema).ok().as_ref() != Some(&unique_target) {
                expr = cast_struct_positionally_physical(
                    expr,
                    &unique_target,
                    is_try,
                    ansi_mode,
                    schema,
                )?;
                expr = wrap_uuid_cast(expr, unique_target_field, uuid_safe, schema)?;
            }
            if unique_target != target_type {
                expr = wrap_struct_rename(expr, target_type, schema)?;
                expr = wrap_uuid_cast(expr, target_ref, uuid_safe, schema)?;
            }
            return Ok(expr);
        }

        let source_type = source_field.data_type().clone();
        let tz_arc: Arc<str> = Arc::from(session_timezone);
        let arrow_tz_label: Arc<str> = Arc::from(
            sail_common_datafusion::utils::datetime::arrow_timezone_label(session_timezone)
                .as_ref(),
        );
        let override_string_cast = matches!(
            source_type,
            arrow_schema::DataType::Date32
                | arrow_schema::DataType::Date64
                | arrow_schema::DataType::Time32(_)
                | arrow_schema::DataType::Time64(_)
                | arrow_schema::DataType::Duration(_)
                | arrow_schema::DataType::Interval(_)
                | arrow_schema::DataType::Timestamp(_, _)
                | arrow_schema::DataType::List(_)
                | arrow_schema::DataType::LargeList(_)
                | arrow_schema::DataType::FixedSizeList(_, _)
                | arrow_schema::DataType::ListView(_)
                | arrow_schema::DataType::LargeListView(_)
                | arrow_schema::DataType::Struct(_)
                | arrow_schema::DataType::Map(_, _)
        );

        match (&source_type, &target_type) {
            (
                arrow_schema::DataType::Date32 | arrow_schema::DataType::Date64,
                arrow_schema::DataType::Timestamp(unit, Some(target_tz)),
            ) => {
                return cast_timestamp_ntz_to_ltz_physical(
                    child,
                    session_timezone,
                    *unit,
                    target_tz,
                    is_try,
                    schema,
                );
            }
            (
                arrow_schema::DataType::Timestamp(_, None),
                arrow_schema::DataType::Timestamp(unit, Some(target_tz)),
            ) => {
                return cast_timestamp_ntz_to_ltz_physical(
                    child,
                    session_timezone,
                    *unit,
                    target_tz,
                    is_try,
                    schema,
                );
            }
            (
                arrow_schema::DataType::Timestamp(_, Some(_)),
                arrow_schema::DataType::Timestamp(unit, None),
            ) => {
                return cast_timestamp_ltz_to_ntz_physical(
                    child,
                    session_timezone,
                    *unit,
                    is_try,
                    schema,
                );
            }
            (
                arrow_schema::DataType::Timestamp(unit, Some(src_tz)),
                arrow_schema::DataType::Date32,
            ) => {
                let relabeled: Arc<dyn PhysicalExpr> = if src_tz.as_ref() != arrow_tz_label.as_ref()
                {
                    Arc::new(CastExpr::new(
                        child,
                        arrow_schema::DataType::Timestamp(*unit, Some(Arc::clone(&arrow_tz_label))),
                        None,
                    ))
                } else {
                    child
                };
                return if is_try || !ansi_mode {
                    Ok(Arc::new(TryCastExpr::new(
                        relabeled,
                        arrow_schema::DataType::Date32,
                    )))
                } else {
                    let options = CastOptions {
                        safe: false,
                        ..CastOptions::default()
                    };
                    Ok(Arc::new(CastExpr::new(
                        relabeled,
                        arrow_schema::DataType::Date32,
                        Some(options),
                    )))
                };
            }
            (
                from,
                arrow_schema::DataType::Timestamp(time_unit, _)
                | arrow_schema::DataType::Duration(time_unit),
            ) if from.is_numeric() => {
                let multiplier = match time_unit {
                    arrow_schema::TimeUnit::Second => 1_i64,
                    arrow_schema::TimeUnit::Millisecond => 1_000_i64,
                    arrow_schema::TimeUnit::Microsecond => 1_000_000_i64,
                    arrow_schema::TimeUnit::Nanosecond => 1_000_000_000_i64,
                };
                let scaled: Arc<dyn PhysicalExpr> = if from.is_integer() {
                    let as_i64: Arc<dyn PhysicalExpr> =
                        if matches!(from, arrow_schema::DataType::Int64) {
                            child
                        } else {
                            Arc::new(CastExpr::new(child, arrow_schema::DataType::Int64, None))
                        };
                    if multiplier == 1 {
                        as_i64
                    } else {
                        Arc::new(BinaryExpr::new(
                            as_i64,
                            Operator::Multiply,
                            Arc::new(Literal::new(ScalarValue::Int64(Some(multiplier)))),
                        ))
                    }
                } else {
                    let as_f64: Arc<dyn PhysicalExpr> =
                        if matches!(from, arrow_schema::DataType::Float64) {
                            child
                        } else {
                            Arc::new(CastExpr::new(child, arrow_schema::DataType::Float64, None))
                        };
                    let prod: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                        as_f64,
                        Operator::Multiply,
                        Arc::new(Literal::new(ScalarValue::Float64(Some(multiplier as f64)))),
                    ));
                    Arc::new(CastExpr::new(prod, arrow_schema::DataType::Int64, None))
                };
                return if is_try || !ansi_mode {
                    Ok(Arc::new(TryCastExpr::new(scaled, target_type)))
                } else {
                    let options = CastOptions {
                        safe: false,
                        ..CastOptions::default()
                    };
                    Ok(Arc::new(CastExpr::new(scaled, target_type, Some(options))))
                };
            }
            (
                arrow_schema::DataType::Timestamp(time_unit, _)
                | arrow_schema::DataType::Duration(time_unit),
                to,
            ) if to.is_numeric() => {
                let multiplier = match time_unit {
                    arrow_schema::TimeUnit::Second => 1_i64,
                    arrow_schema::TimeUnit::Millisecond => 1_000_i64,
                    arrow_schema::TimeUnit::Microsecond => 1_000_000_i64,
                    arrow_schema::TimeUnit::Nanosecond => 1_000_000_000_i64,
                };
                let raw_i64: Arc<dyn PhysicalExpr> =
                    Arc::new(CastExpr::new(child, arrow_schema::DataType::Int64, None));
                let seconds: Arc<dyn PhysicalExpr> = if to.is_integer() {
                    if multiplier == 1 {
                        raw_i64
                    } else {
                        Arc::new(BinaryExpr::new(
                            raw_i64,
                            Operator::Divide,
                            Arc::new(Literal::new(ScalarValue::Int64(Some(multiplier)))),
                        ))
                    }
                } else {
                    let raw_f64: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
                        raw_i64,
                        arrow_schema::DataType::Float64,
                        None,
                    ));
                    Arc::new(BinaryExpr::new(
                        raw_f64,
                        Operator::Divide,
                        Arc::new(Literal::new(ScalarValue::Float64(Some(multiplier as f64)))),
                    ))
                };
                if seconds.data_type(schema).ok().as_ref() == Some(&target_type) {
                    return Ok(seconds);
                }
                return if is_try || !ansi_mode {
                    Ok(Arc::new(TryCastExpr::new(seconds, target_type)))
                } else {
                    let options = CastOptions {
                        safe: false,
                        ..CastOptions::default()
                    };
                    Ok(Arc::new(CastExpr::new(seconds, target_type, Some(options))))
                };
            }
            (
                arrow_schema::DataType::Utf8
                | arrow_schema::DataType::LargeUtf8
                | arrow_schema::DataType::Utf8View,
                arrow_schema::DataType::Date32,
            ) => {
                let udf = datafusion_expr::ScalarUDF::from(
                    sail_function::scalar::datetime::date::Date::new(is_try || !ansi_mode),
                );
                return wrap_scalar_udf_call(udf, vec![child], schema);
            }
            (
                arrow_schema::DataType::Utf8
                | arrow_schema::DataType::LargeUtf8
                | arrow_schema::DataType::Utf8View,
                arrow_schema::DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, tz),
            ) => {
                let udf = datafusion_expr::ScalarUDF::from(
                    sail_function::scalar::datetime::timestamp::Timestamp::try_new(
                        tz.as_ref().map(|_| Arc::clone(&tz_arc)),
                        ansi_mode,
                        is_try,
                    )?,
                );
                let parsed = wrap_scalar_udf_call(udf, vec![child], schema)?;
                if parsed.data_type(schema).ok().as_ref() != Some(&target_type) {
                    return Ok(Arc::new(CastExpr::new(parsed, target_type, None)));
                }
                return Ok(parsed);
            }
            (
                arrow_schema::DataType::Utf8
                | arrow_schema::DataType::LargeUtf8
                | arrow_schema::DataType::Utf8View,
                arrow_schema::DataType::Int32,
            ) if !ansi_mode && !is_try => {
                let udf = datafusion_expr::ScalarUDF::from(
                    sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32::new(
                    ),
                );
                return wrap_scalar_udf_call(udf, vec![child], schema);
            }
            (arrow_schema::DataType::Interval(arrow_schema::IntervalUnit::YearMonth), to)
                if to.is_integer() =>
            {
                let udf = datafusion_expr::ScalarUDF::from(
                    sail_function::scalar::datetime::interval::YearMonthIntervalMonths::new(),
                );
                let months = wrap_scalar_udf_call(udf, vec![child], schema)?;
                let is_year_end = source_interval_meta
                    .as_deref()
                    .and_then(|v| sail_common::spec::SparkIntervalMetadata::from_json(v).ok())
                    .is_some_and(|meta| {
                        matches!(
                            meta,
                            sail_common::spec::SparkIntervalMetadata::YearMonth {
                                end_field: sail_common::spec::YearMonthIntervalField::Year,
                                ..
                            }
                        )
                    });
                let value: Arc<dyn PhysicalExpr> = if is_year_end {
                    Arc::new(BinaryExpr::new(
                        months,
                        Operator::Divide,
                        Arc::new(Literal::new(ScalarValue::Int32(Some(12)))),
                    ))
                } else {
                    months
                };
                return if is_try || !ansi_mode {
                    Ok(Arc::new(TryCastExpr::new(value, target_type)))
                } else {
                    let options = CastOptions {
                        safe: false,
                        ..CastOptions::default()
                    };
                    Ok(Arc::new(CastExpr::new(value, target_type, Some(options))))
                };
            }
            (
                arrow_schema::DataType::Utf8
                | arrow_schema::DataType::LargeUtf8
                | arrow_schema::DataType::Utf8View,
                arrow_schema::DataType::Int8
                | arrow_schema::DataType::Int16
                | arrow_schema::DataType::Int32
                | arrow_schema::DataType::Int64,
            ) if !is_try && !ansi_mode => {
                if let Some(lit) = child.downcast_ref::<Literal>()
                    && let Some(raw_opt) = lit.value().try_as_str()
                {
                    let parsed = raw_opt.and_then(|s| {
                        sail_function::scalar::conversion::cast_string_to_int32::parse_spark_legacy_string_to_i64(s)
                    });
                    let scalar = match target_type {
                        arrow_schema::DataType::Int8 => {
                            ScalarValue::Int8(parsed.and_then(|v| i8::try_from(v).ok()))
                        }
                        arrow_schema::DataType::Int16 => {
                            ScalarValue::Int16(parsed.and_then(|v| i16::try_from(v).ok()))
                        }
                        arrow_schema::DataType::Int32 => {
                            ScalarValue::Int32(parsed.and_then(|v| i32::try_from(v).ok()))
                        }
                        arrow_schema::DataType::Int64 => ScalarValue::Int64(parsed),
                        _ => unreachable!(),
                    };
                    return Ok(Arc::new(Literal::new(scalar)));
                }
                if matches!(target_type, arrow_schema::DataType::Int32) {
                    let udf = datafusion_expr::ScalarUDF::from(
                        sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32::new(),
                    );
                    return wrap_scalar_udf_call(udf, vec![child], schema);
                }
            }
            (
                arrow_schema::DataType::Utf8
                | arrow_schema::DataType::LargeUtf8
                | arrow_schema::DataType::Utf8View,
                arrow_schema::DataType::Interval(arrow_schema::IntervalUnit::YearMonth),
            ) => {
                let target_meta = target_field
                    .metadata()
                    .get(sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY)
                    .and_then(|v| sail_common::spec::SparkIntervalMetadata::from_json(v).ok());
                let udf = datafusion_expr::ScalarUDF::from(
                    sail_function::scalar::datetime::interval::YearMonthInterval::new(
                        target_meta,
                        is_try,
                    ),
                );
                return wrap_scalar_udf_call(udf, vec![child], schema);
            }
            (
                arrow_schema::DataType::Utf8
                | arrow_schema::DataType::LargeUtf8
                | arrow_schema::DataType::Utf8View,
                arrow_schema::DataType::Duration(arrow_schema::TimeUnit::Microsecond),
            ) => {
                let target_meta = target_field
                    .metadata()
                    .get(sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY)
                    .and_then(|v| sail_common::spec::SparkIntervalMetadata::from_json(v).ok());
                let udf = datafusion_expr::ScalarUDF::from(
                    sail_function::scalar::datetime::interval::DayTimeInterval::new(
                        target_meta,
                        is_try,
                    ),
                );
                return wrap_scalar_udf_call(udf, vec![child], schema);
            }
            (
                arrow_schema::DataType::Utf8
                | arrow_schema::DataType::LargeUtf8
                | arrow_schema::DataType::Utf8View,
                arrow_schema::DataType::Interval(arrow_schema::IntervalUnit::MonthDayNano),
            ) => {
                let udf = datafusion_expr::ScalarUDF::from(
                    sail_function::scalar::datetime::interval::CalendarInterval::default(),
                );
                return wrap_scalar_udf_call(udf, vec![child], schema);
            }
            (
                arrow_schema::DataType::Float32 | arrow_schema::DataType::Float64,
                arrow_schema::DataType::Decimal128(precision, scale),
            ) => {
                let udf = datafusion_expr::ScalarUDF::from(
                    sail_function::scalar::conversion::float_to_decimal::FloatToDecimal::new(
                        *precision,
                        *scale,
                        is_try || !ansi_mode,
                    ),
                );
                return wrap_scalar_udf_call(udf, vec![child], schema);
            }
            (_, arrow_schema::DataType::Utf8) if override_string_cast => {
                let udf = datafusion_expr::ScalarUDF::from(
                    sail_function::scalar::conversion::to_string::ToUtf8::new()
                        .with_timezone(Some(tz_arc)),
                );
                let mut args = vec![child];
                if let Some(meta) = source_interval_meta {
                    args.push(Arc::new(Literal::new(ScalarValue::Utf8(Some(meta)))));
                }
                return wrap_scalar_udf_call(udf, args, schema);
            }
            (_, arrow_schema::DataType::LargeUtf8) if override_string_cast => {
                let udf = datafusion_expr::ScalarUDF::from(
                    sail_function::scalar::conversion::to_string::ToLargeUtf8::new()
                        .with_timezone(Some(tz_arc)),
                );
                let mut args = vec![child];
                if let Some(meta) = source_interval_meta {
                    args.push(Arc::new(Literal::new(ScalarValue::Utf8(Some(meta)))));
                }
                return wrap_scalar_udf_call(udf, args, schema);
            }
            (_, arrow_schema::DataType::Utf8View) if override_string_cast => {
                let udf = datafusion_expr::ScalarUDF::from(
                    sail_function::scalar::conversion::to_string::ToUtf8View::new()
                        .with_timezone(Some(tz_arc)),
                );
                let mut args = vec![child];
                if let Some(meta) = source_interval_meta {
                    args.push(Arc::new(Literal::new(ScalarValue::Utf8(Some(meta)))));
                }
                return wrap_scalar_udf_call(udf, args, schema);
            }
            _ => {}
        }

        return cast_struct_positionally_physical(child, &target_type, is_try, ansi_mode, schema);
    }
    if is_try || !ansi_mode {
        Ok(Arc::new(TryCastExpr::new(child, target_type)))
    } else {
        let options = CastOptions {
            safe: false,
            ..CastOptions::default()
        };
        Ok(Arc::new(CastExpr::new(child, target_type, Some(options))))
    }
}

fn cast_struct_positionally_physical(
    child: Arc<dyn PhysicalExpr>,
    to: &arrow_schema::DataType,
    is_try: bool,
    ansi_mode: bool,
    schema: &arrow_schema::Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let from = child.data_type(schema)?;
    let target = unique_struct_field_names(to);
    let renamed_type = build_positional_struct_rename_type(&from, &target);
    let prepare_for_cast = &target != to && renamed_type != target;
    let renamed = if renamed_type != from || prepare_for_cast {
        wrap_struct_rename_with_prepare(child, renamed_type.clone(), prepare_for_cast, schema)?
    } else {
        child
    };
    let converted: Arc<dyn PhysicalExpr> = if renamed_type == target {
        renamed
    } else if is_try || !ansi_mode {
        Arc::new(TryCastExpr::new(renamed, target.clone()))
    } else {
        let options = CastOptions {
            safe: false,
            ..CastOptions::default()
        };
        Arc::new(CastExpr::new(renamed, target.clone(), Some(options)))
    };
    if &target != to {
        wrap_struct_rename(converted, to.clone(), schema)
    } else {
        Ok(converted)
    }
}

fn unique_struct_field_names(data_type: &arrow_schema::DataType) -> arrow_schema::DataType {
    let nested = |field: &Arc<arrow_schema::Field>| {
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(unique_struct_field_names(field.data_type())),
        )
    };
    match data_type {
        arrow_schema::DataType::Struct(fields) => {
            let mut names = std::collections::HashSet::new();
            let duplicate = fields.iter().any(|field| !names.insert(field.name()));
            arrow_schema::DataType::Struct(
                fields
                    .iter()
                    .enumerate()
                    .map(|(index, field)| {
                        let field = nested(field);
                        if duplicate {
                            Arc::new(
                                field
                                    .as_ref()
                                    .clone()
                                    .with_name(format!("__sail_cast_{index}")),
                            )
                        } else {
                            field
                        }
                    })
                    .collect(),
            )
        }
        arrow_schema::DataType::List(field) => arrow_schema::DataType::List(nested(field)),
        arrow_schema::DataType::LargeList(field) => {
            arrow_schema::DataType::LargeList(nested(field))
        }
        arrow_schema::DataType::FixedSizeList(field, size) => {
            arrow_schema::DataType::FixedSizeList(nested(field), *size)
        }
        arrow_schema::DataType::Map(field, sorted) => {
            arrow_schema::DataType::Map(nested(field), *sorted)
        }
        _ => data_type.clone(),
    }
}

fn wrap_struct_rename_with_prepare(
    child: Arc<dyn PhysicalExpr>,
    target_type: arrow_schema::DataType,
    prepare_for_cast: bool,
    schema: &arrow_schema::Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let udf = datafusion_expr::ScalarUDF::from(
        sail_function::scalar::r#struct::struct_rename::StructRename::new(target_type),
    );
    let args = if prepare_for_cast {
        vec![
            child,
            Arc::new(Literal::new(ScalarValue::Boolean(Some(true)))),
        ]
    } else {
        vec![child]
    };
    wrap_scalar_udf_call(udf, args, schema)
}

fn wrap_struct_rename(
    child: Arc<dyn PhysicalExpr>,
    target_type: arrow_schema::DataType,
    schema: &arrow_schema::Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    wrap_struct_rename_with_prepare(child, target_type, false, schema)
}

fn wrap_uuid_cast(
    child: Arc<dyn PhysicalExpr>,
    target: Arc<arrow_schema::Field>,
    safe: bool,
    schema: &arrow_schema::Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let udf =
        datafusion_expr::ScalarUDF::from(sail_common_datafusion::uuid::UuidCast::new(target, safe));
    wrap_scalar_udf_call(udf, vec![child], schema)
}

fn wrap_variant_cast(
    child: Arc<dyn PhysicalExpr>,
    target_type: &arrow_schema::DataType,
    safe: bool,
    timezone: Arc<str>,
    schema: &arrow_schema::Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let target_str = arrow_type_to_spark_simple_string(target_type);
    let udf = datafusion_expr::ScalarUDF::from(
        sail_function::scalar::variant::variant_get::VariantGet::new(safe, timezone),
    );
    let path_lit: Arc<dyn PhysicalExpr> =
        Arc::new(Literal::new(ScalarValue::Utf8(Some("$".to_string()))));
    let type_lit: Arc<dyn PhysicalExpr> =
        Arc::new(Literal::new(ScalarValue::Utf8(Some(target_str))));
    wrap_scalar_udf_call(udf, vec![child, path_lit, type_lit], schema)
}

fn arrow_type_to_spark_simple_string(dt: &arrow_schema::DataType) -> String {
    match dt {
        arrow_schema::DataType::Null => "void".to_string(),
        arrow_schema::DataType::Boolean => "boolean".to_string(),
        arrow_schema::DataType::Int8 => "tinyint".to_string(),
        arrow_schema::DataType::Int16 => "smallint".to_string(),
        arrow_schema::DataType::Int32 => "int".to_string(),
        arrow_schema::DataType::Int64 => "bigint".to_string(),
        arrow_schema::DataType::Float16 | arrow_schema::DataType::Float32 => "float".to_string(),
        arrow_schema::DataType::Float64 => "double".to_string(),
        arrow_schema::DataType::Decimal128(p, s) | arrow_schema::DataType::Decimal256(p, s) => {
            format!("decimal({p},{s})")
        }
        arrow_schema::DataType::Utf8
        | arrow_schema::DataType::LargeUtf8
        | arrow_schema::DataType::Utf8View => "string".to_string(),
        arrow_schema::DataType::Binary
        | arrow_schema::DataType::LargeBinary
        | arrow_schema::DataType::BinaryView
        | arrow_schema::DataType::FixedSizeBinary(_) => "binary".to_string(),
        arrow_schema::DataType::Date32 | arrow_schema::DataType::Date64 => "date".to_string(),
        arrow_schema::DataType::Timestamp(_, Some(_)) => "timestamp".to_string(),
        arrow_schema::DataType::Timestamp(_, None) => "timestamp_ntz".to_string(),
        arrow_schema::DataType::Time32(_) | arrow_schema::DataType::Time64(_) => "time".to_string(),
        arrow_schema::DataType::List(f)
        | arrow_schema::DataType::LargeList(f)
        | arrow_schema::DataType::FixedSizeList(f, _) => {
            format!(
                "array<{}>",
                arrow_type_to_spark_simple_string(f.data_type())
            )
        }
        arrow_schema::DataType::Struct(fields) => {
            let parts: Vec<String> = fields
                .iter()
                .map(|f| {
                    format!(
                        "{}:{}",
                        f.name(),
                        arrow_type_to_spark_simple_string(f.data_type())
                    )
                })
                .collect();
            format!("struct<{}>", parts.join(","))
        }
        arrow_schema::DataType::Map(entries, _) => {
            if let arrow_schema::DataType::Struct(kv) = entries.data_type()
                && kv.len() == 2
            {
                format!(
                    "map<{},{}>",
                    arrow_type_to_spark_simple_string(kv[0].data_type()),
                    arrow_type_to_spark_simple_string(kv[1].data_type())
                )
            } else {
                "map<string,string>".to_string()
            }
        }
        _ => "string".to_string(),
    }
}
