// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, LazyLock};

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, IntervalUnit, TimeUnit};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, DFSchemaRef, Result as DataFusionResult, ScalarValue};
use datafusion_expr::expr::{BinaryExpr, HigherOrderFunction, InList, Lambda, LambdaVariable};
use datafusion_expr::{ExprSchemable, HigherOrderUDF, ScalarUDF, cast, expr, lit};
use datafusion_expr_common::operator::Operator;
use datafusion_functions::core::get_field;
use sail_common::spec;
use sail_common_datafusion::data_type::{unwrap_dictionary_and_ree, widen_ree_values_nullable};
use sail_common_datafusion::metadata::{
    SAIL_TIME_PRECISION_METADATA_KEY, coerce_nested_type, coerced_type_field,
    field_spark_interval_metadata_raw,
};
use sail_common_datafusion::type_coercion::binary_type_coercion::{
    comparison_coercion_with_session_timezone, try_type_union_resolution,
};
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::array::array_transform::ArrayTransform;
use sail_function::scalar::conditional::SparkNullIf;
use sail_function::scalar::conversion::to_string::ToUtf8;
use sail_function::scalar::r#struct::struct_rename::StructRename;
use sail_function::scalar::r#struct::update_struct_field::UpdateStructField;
use sail_logical_optimizer::type_coercion::{
    case_result_type, cast_case_result_value, cast_nested_value, cast_with_coerced_time_precision,
    coerce_array_signature_time_arguments, pin_nested_comparison_value,
};

use super::cast::build_rename_target_type;
use super::struct_comparison::{align_comparison_inputs, struct_field_names_equal};
use crate::config::PlanConfig;
use crate::error::PlanResult;
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::state::PlanResolverState;

static SPARK_IN_ARRAY_TRANSFORM_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArrayTransform::new())));

enum TimestampStringInCoercion {
    ToString,
    ToTimestamp {
        is_ltz: bool,
        unit: TimeUnit,
    },
    List {
        null_input_type: DataType,
        element: Box<TimestampStringInCoercion>,
    },
    Struct {
        null_input_type: DataType,
        field_names: Vec<String>,
        fields: Vec<Option<TimestampStringInCoercion>>,
    },
}

fn find_timestamp_string_in_coercion(
    data_types: &[DataType],
    ansi_mode: bool,
    case_sensitive: bool,
) -> Option<TimestampStringInCoercion> {
    let non_null_types = data_types
        .iter()
        .map(unwrap_dictionary_and_ree)
        .filter(|data_type| !data_type.is_null())
        .cloned()
        .collect::<Vec<_>>();
    let first = non_null_types.first()?;

    match first {
        DataType::List(_) | DataType::LargeList(_) => {
            let fields = non_null_types
                .iter()
                .map(|data_type| match data_type {
                    DataType::List(field) | DataType::LargeList(field) => Some(field.as_ref()),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?;
            let element_types = fields
                .iter()
                .map(|field| field.data_type().clone())
                .collect::<Vec<_>>();
            let element =
                find_timestamp_string_in_coercion(&element_types, ansi_mode, case_sensitive)?;
            return Some(TimestampStringInCoercion::List {
                null_input_type: first.clone(),
                element: Box::new(element),
            });
        }
        DataType::Struct(first_fields) => {
            let structs = non_null_types
                .iter()
                .map(|data_type| match data_type {
                    DataType::Struct(fields) => Some(fields),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?;
            if structs.iter().any(|fields| {
                fields.len() != first_fields.len()
                    || fields
                        .iter()
                        .zip(first_fields.iter())
                        .any(|(field, first)| {
                            !struct_field_names_equal(field.name(), first.name(), case_sensitive)
                        })
            }) {
                return None;
            }

            let fields = first_fields
                .iter()
                .enumerate()
                .map(|(index, _)| {
                    let field_types = structs
                        .iter()
                        .map(|fields| fields[index].data_type().clone())
                        .collect::<Vec<_>>();
                    find_timestamp_string_in_coercion(&field_types, ansi_mode, case_sensitive)
                })
                .collect::<Vec<_>>();
            if fields.iter().all(Option::is_none) {
                return None;
            }
            return Some(TimestampStringInCoercion::Struct {
                null_input_type: first.clone(),
                field_names: first_fields
                    .iter()
                    .map(|field| field.name().clone())
                    .collect(),
                fields,
            });
        }
        _ => {}
    }

    let has_timestamp = non_null_types
        .iter()
        .any(|data_type| matches!(data_type, DataType::Timestamp(_, _)));
    let has_string = non_null_types.iter().any(is_string_type);
    if !has_timestamp || !has_string {
        return None;
    }

    if !ansi_mode {
        return data_types
            .iter()
            .all(non_ansi_in_string_promotable)
            .then_some(TimestampStringInCoercion::ToString);
    }

    if !data_types.iter().all(|data_type| {
        let raw = unwrap_dictionary_and_ree(data_type);
        raw.is_null()
            || raw.is_string()
            || matches!(
                raw,
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
            )
    }) {
        return None;
    }

    let is_ltz = non_null_types
        .iter()
        .any(|data_type| matches!(data_type, DataType::Timestamp(_, Some(_))));
    let unit =
        non_null_types
            .iter()
            .fold(TimeUnit::Microsecond, |acc, data_type| match data_type {
                DataType::Timestamp(u, _) => acc.max(*u),
                _ => acc,
            });
    Some(TimestampStringInCoercion::ToTimestamp { is_ltz, unit })
}

fn apply_timestamp_string_in_coercion(
    expression: expr::Expr,
    data_type: &DataType,
    coercion: &TimestampStringInCoercion,
    schema: &DFSchemaRef,
    session_timezone: &Arc<str>,
    list_depth: usize,
) -> DataFusionResult<expr::Expr> {
    if !timestamp_string_coercion_requires_rewrite(data_type, coercion) {
        return Ok(expression);
    }

    match coercion {
        TimestampStringInCoercion::ToString => {
            if unwrap_dictionary_and_ree(data_type).is_null() {
                Ok(cast(expression, DataType::Utf8))
            } else {
                stringify_non_ansi_expression(expression, data_type, schema, session_timezone)
            }
        }
        TimestampStringInCoercion::ToTimestamp { is_ltz, unit } => {
            let target_type = DataType::Timestamp(*unit, is_ltz.then(|| Arc::from("UTC")));
            Ok(if data_type == &target_type {
                expression
            } else {
                cast(expression, target_type)
            })
        }
        TimestampStringInCoercion::List {
            null_input_type,
            element,
        } => {
            let mut expression = expression;
            let data_type = if data_type.is_null() {
                expression = cast(expression, null_input_type.clone());
                null_input_type
            } else {
                data_type
            };
            let field = match data_type {
                DataType::List(field) | DataType::LargeList(field) => Arc::clone(field),
                _ => return Ok(expression),
            };
            let parameter = format!("__sail_in_element_{list_depth}");
            let variable = expr::Expr::LambdaVariable(LambdaVariable::new(
                parameter.clone(),
                Some(Arc::clone(&field)),
            ));
            let body = apply_timestamp_string_in_coercion(
                variable,
                field.data_type(),
                element,
                schema,
                session_timezone,
                list_depth + 1,
            )?;
            Ok(expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
                Arc::clone(&SPARK_IN_ARRAY_TRANSFORM_UDF),
                vec![
                    expression,
                    expr::Expr::Lambda(Lambda::new(vec![parameter], body)),
                ],
            )))
        }
        TimestampStringInCoercion::Struct {
            null_input_type,
            field_names,
            fields: field_coercions,
        } => {
            let mut expression = expression;
            let data_type = if data_type.is_null() {
                expression = cast(expression, null_input_type.clone());
                null_input_type
            } else {
                data_type
            };
            let source_fields = match data_type {
                DataType::Struct(fields) => fields,
                _ => return Ok(expression),
            };

            let unique_names = (0..source_fields.len())
                .map(|index| format!("__sail_in_field_{index}"))
                .collect::<Vec<_>>();
            let unique_fields = source_fields
                .iter()
                .zip(&unique_names)
                .map(|(field, name)| Arc::new(field.as_ref().clone().with_name(name)))
                .collect::<Vec<Arc<Field>>>();
            expression = ScalarUDF::from(StructRename::new(DataType::Struct(Fields::from(
                unique_fields,
            ))))
            .call(vec![expression]);

            for ((field, field_coercion), unique_name) in
                source_fields.iter().zip(field_coercions).zip(&unique_names)
            {
                let Some(field_coercion) = field_coercion else {
                    continue;
                };
                let value = get_field().call(vec![expression.clone(), lit(unique_name.clone())]);
                let value = apply_timestamp_string_in_coercion(
                    value,
                    field.data_type(),
                    field_coercion,
                    schema,
                    session_timezone,
                    list_depth,
                )?;
                expression = ScalarUDF::from(UpdateStructField::new(vec![unique_name.clone()]))
                    .call(vec![expression, value]);
            }

            let DataType::Struct(updated_fields) = expression.get_type(schema.as_ref())? else {
                return Ok(expression);
            };
            let output_fields = updated_fields
                .iter()
                .zip(field_names)
                .map(|(field, name)| Arc::new(field.as_ref().clone().with_name(name)))
                .collect::<Vec<Arc<Field>>>();
            Ok(
                ScalarUDF::from(StructRename::new(DataType::Struct(Fields::from(
                    output_fields,
                ))))
                .call(vec![expression]),
            )
        }
    }
}

fn timestamp_string_coercion_requires_rewrite(
    data_type: &DataType,
    coercion: &TimestampStringInCoercion,
) -> bool {
    match coercion {
        TimestampStringInCoercion::ToString => !is_string_type(data_type),
        TimestampStringInCoercion::ToTimestamp { is_ltz, unit } => {
            let canonical_tz: Option<Arc<str>> = is_ltz.then(|| Arc::from("UTC"));
            data_type != &DataType::Timestamp(*unit, canonical_tz)
        }
        TimestampStringInCoercion::List { element, .. } => {
            data_type.is_null()
                || match data_type {
                    DataType::List(field) | DataType::LargeList(field) => {
                        timestamp_string_coercion_requires_rewrite(field.data_type(), element)
                    }
                    _ => false,
                }
        }
        TimestampStringInCoercion::Struct {
            field_names,
            fields: field_coercions,
            ..
        } => {
            data_type.is_null()
                || match data_type {
                    DataType::Struct(fields) => fields.iter().enumerate().any(|(index, field)| {
                        field.name() != &field_names[index]
                            || field_coercions[index].as_ref().is_some_and(|coercion| {
                                timestamp_string_coercion_requires_rewrite(
                                    field.data_type(),
                                    coercion,
                                )
                            })
                    }),
                    _ => false,
                }
        }
    }
}

/// Apply Spark's numeric precision and timestamp parsing rules before native coercion.
pub(super) fn coerce_comparison_predicate(
    expression: expr::Expr,
    schema: &DFSchemaRef,
    config: &PlanConfig,
) -> PlanResult<expr::Expr> {
    Ok(match expression {
        expr::Expr::BinaryExpr(BinaryExpr { left, op, right }) if is_comparison(op) => {
            let (left, right) = coerce_comparison_pair(*left, *right, op, schema, config)?;
            expr::Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right)))
        }
        expr::Expr::Case(mut case) if case.expr.is_none() => {
            case.when_then_expr = case
                .when_then_expr
                .into_iter()
                .map(|(when, then)| {
                    Ok((
                        Box::new(coerce_comparison_predicate(*when, schema, config)?),
                        then,
                    ))
                })
                .collect::<PlanResult<Vec<_>>>()?;
            expr::Expr::Case(case)
        }
        expr::Expr::ScalarFunction(mut func) if func.func.inner().is::<SparkNullIf>() => {
            let (left, right) = func.args.two()?;
            let orig_left_type = left.get_type(schema.as_ref())?;
            let ((aligned_left, left_renamed), (aligned_right, _)) = align_comparison_inputs(
                vec![(left, schema.as_ref()), (right, schema.as_ref())],
                config.case_sensitive,
            )?
            .two()?;
            let restore_type = if left_renamed {
                let aligned_left_type = aligned_left.get_type(schema.as_ref())?;
                let aligned_right_type = aligned_right.get_type(schema.as_ref())?;
                let target = if let Ok(coerced) = func
                    .func
                    .inner()
                    .coerce_types(&[aligned_left_type, aligned_right_type])
                    && let Some(coerced_lhs) = coerced.into_iter().next()
                {
                    build_rename_target_type(
                        &widen_ree_values_nullable(&coerced_lhs),
                        &orig_left_type,
                    )
                } else {
                    widen_ree_values_nullable(&orig_left_type)
                };
                Some(target)
            } else {
                None
            };
            func.args = vec![aligned_left, aligned_right];
            let nullif_expr = expr::Expr::ScalarFunction(func);
            match restore_type {
                Some(target_type) => {
                    ScalarUDF::from(StructRename::new(target_type)).call(vec![nullif_expr])
                }
                None => nullif_expr,
            }
        }
        expr::Expr::InList(InList {
            expr,
            list,
            negated,
        }) => {
            let inputs = std::iter::once(*expr)
                .chain(list)
                .map(|value| (value, schema.as_ref()))
                .collect();
            let (first, rest) =
                align_comparison_inputs(inputs, config.case_sensitive)?.at_least_one()?;
            let mut expr = Box::new(first.0);
            let mut list = rest.into_iter().map(|(value, _)| value).collect::<Vec<_>>();
            let mut expr_type = expr.get_type(schema.as_ref())?;
            let mut list_types = list
                .iter()
                .map(|value| value.get_type(schema.as_ref()))
                .collect::<DataFusionResult<Vec<_>>>()?;
            let mut data_types = Vec::with_capacity(list_types.len() + 1);
            data_types.push(expr_type.clone());
            data_types.extend(list_types.iter().cloned());

            let mut widened = false;
            let column = matches!(expr.as_ref(), expr::Expr::Column(_));
            if config.ansi_mode
                && widens_float_comparison(
                    &std::iter::once((expr.as_ref(), &expr_type))
                        .chain(list.iter().zip(&list_types))
                        .collect::<Vec<_>>(),
                )
                && let Some(targets) =
                    ansi_float_comparison_types(&data_types, config.case_sensitive)
            {
                if let Some((expr_target, list_targets)) = targets.split_first() {
                    widened = true;
                    expr = Box::new(pin_nested_comparison_value(*expr, &expr_type, expr_target));
                    list = list
                        .into_iter()
                        .zip(&list_types)
                        .zip(list_targets)
                        .map(|((value, from), to)| pin_nested_comparison_value(value, from, to))
                        .collect();
                    expr_type = expr_target.clone();
                    list_types = list_targets.to_vec();
                }
                data_types = targets;
            }

            let Some(coercion) = find_timestamp_string_in_coercion(
                &data_types,
                config.ansi_mode,
                config.case_sensitive,
            ) else {
                // DataFusion rewrites a short IN list on a column into equalities, which merge
                // -0.0 and 0.0; its IN set does not. Keep that rewrite for the cast column.
                if widened
                    && column
                    && (1..=3).contains(&list.len())
                    && !list.iter().any(is_null_literal_expression)
                {
                    return Ok(recursive_list_in_as_comparisons(*expr, list, negated));
                }
                return Ok(expr::Expr::InList(InList::new(expr, list, negated)));
            };
            let has_null_list_value = list.iter().any(is_null_literal_expression);
            let recursive_list_coercion =
                matches!(&coercion, TimestampStringInCoercion::List { .. });

            let expr = apply_timestamp_string_in_coercion(
                *expr,
                &expr_type,
                &coercion,
                schema,
                &config.session_timezone,
                0,
            )?;
            let list = list
                .into_iter()
                .zip(list_types)
                .map(|(value, data_type)| {
                    apply_timestamp_string_in_coercion(
                        value,
                        &data_type,
                        &coercion,
                        schema,
                        &config.session_timezone,
                        0,
                    )
                })
                .collect::<DataFusionResult<Vec<_>>>()?;
            if recursive_list_coercion && has_null_list_value && !expr.is_volatile() {
                // A static nested IN set can miss an equal value when the set also contains NULL.
                // Spark defines IN as a Kleene equality disjunction for non-volatile operands.
                recursive_list_in_as_comparisons(expr, list, negated)
            } else {
                expr::Expr::InList(InList::new(Box::new(expr), list, negated))
            }
        }
        expression => expression,
    })
}

fn is_null_literal_expression(expression: &expr::Expr) -> bool {
    match expression {
        expr::Expr::Literal(value, _) => value.is_null(),
        expr::Expr::Alias(alias) => is_null_literal_expression(&alias.expr),
        expr::Expr::Cast(datafusion_expr::expr::Cast { expr, .. })
        | expr::Expr::TryCast(datafusion_expr::expr::TryCast { expr, .. }) => {
            is_null_literal_expression(expr)
        }
        _ => false,
    }
}

fn recursive_list_in_as_comparisons(
    expression: expr::Expr,
    list: Vec<expr::Expr>,
    negated: bool,
) -> expr::Expr {
    let mut comparisons = list.into_iter().map(|value| {
        expr::Expr::BinaryExpr(BinaryExpr::new(
            Box::new(expression.clone()),
            Operator::Eq,
            Box::new(value),
        ))
    });
    let Some(first) = comparisons.next() else {
        return expr::Expr::InList(InList::new(Box::new(expression), vec![], negated));
    };
    let combined = comparisons.fold(first, |left, right| {
        expr::Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left),
            Operator::Or,
            Box::new(right),
        ))
    });
    if negated {
        expr::Expr::Not(Box::new(combined))
    } else {
        combined
    }
}

/// Spark ANSI computes arithmetic and conditionals over integral and FLOAT values as DOUBLE,
/// where native coercion keeps FLOAT.
// TODO: Spark also widens map(), map_concat(), concat() of arrays, set operations, nested
//  array and struct leaves, and FLOAT with DECIMAL to DOUBLE.
pub(super) fn coerce_ansi_float_widening(
    expression: expr::Expr,
    schema: &DFSchemaRef,
    config: &PlanConfig,
) -> DataFusionResult<expr::Expr> {
    if !config.ansi_mode {
        return Ok(expression);
    }
    let widen = |values: Vec<expr::Expr>| -> DataFusionResult<Vec<expr::Expr>> {
        // Leave operands that are not typed yet, such as `grouping_id()`, to native coercion.
        let Ok(types) = values
            .iter()
            .map(|value| value.get_type(schema.as_ref()))
            .collect::<DataFusionResult<Vec<_>>>()
        else {
            return Ok(values);
        };
        let integral = |t: &DataType| {
            matches!(
                t,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            )
        };
        let widened = types.iter().any(|t| matches!(t, DataType::Float32))
            && types.iter().any(integral)
            && types.iter().all(|t| {
                t.is_null() || integral(t) || matches!(t, DataType::Float32 | DataType::Float64)
            });
        Ok(if widened {
            values
                .into_iter()
                .zip(&types)
                .map(|(value, from)| pin_nested_comparison_value(value, from, &DataType::Float64))
                .collect()
        } else {
            values
        })
    };
    Ok(match expression {
        expr::Expr::BinaryExpr(BinaryExpr { left, op, right })
            if matches!(
                op,
                Operator::Plus | Operator::Minus | Operator::Multiply | Operator::Modulo
            ) =>
        {
            let mut operands = widen(vec![*left, *right])?.into_iter();
            match (operands.next(), operands.next()) {
                (Some(left), Some(right)) => {
                    expr::Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right)))
                }
                _ => unreachable!("two operands"),
            }
        }
        expr::Expr::ScalarFunction(mut function)
            if matches!(
                function.name(),
                "coalesce" | "greatest" | "least" | "pmod" | "spark_array"
            ) =>
        {
            function.args = widen(function.args)?;
            expr::Expr::ScalarFunction(function)
        }
        expr::Expr::Case(mut case) => {
            let mut values = case
                .when_then_expr
                .iter()
                .map(|(_, then)| then.as_ref().clone())
                .chain(case.else_expr.as_deref().cloned())
                .collect::<Vec<_>>();
            values = widen(values)?;
            let mut values = values.into_iter();
            for (_, then) in &mut case.when_then_expr {
                if let Some(value) = values.next() {
                    **then = value;
                }
            }
            if let (Some(else_expr), Some(value)) = (case.else_expr.as_mut(), values.next()) {
                **else_expr = value;
            }
            expr::Expr::Case(case)
        }
        expression => expression,
    })
}

/// Casts the values of a conditional expression to their common type and pre-coerces mixed-unit
/// or mixed-precision `TIME` arguments of `ArraySignature` scalar functions.
///
/// DataFusion types a CASE expression by its first non-null result value, and the analyzer
/// casts the values to their common type only after the expression is resolved. Casting the
/// values to the same common type here gives the resolved expression its final type, which
/// enclosing expressions (e.g. `typeof` or the arguments of a function) depend on.
///
/// A value of a nested type is cast even if it already has the common type. Constant folding
/// can make nested fields of the value non-nullable later (e.g. `array(named_struct('a', 1))`),
/// but CASE evaluation requires every value to have exactly the type of the expression.
/// This also applies to the arguments of `coalesce`, which is evaluated as a CASE expression.
///
/// Similarly, scalar UDFs with [`datafusion_expr::TypeSignature::ArraySignature`] delegate
/// type coercion to upstream DataFusion, which does not widen cross-unit `TIME` operands or
/// preserve `sail:time_precision` metadata; pre-coercing them here ensures plan-time type
/// queries (`typeof`, nested casts) observe the unified `TIME` precision before analysis.
pub(super) fn coerce_conditional_values(
    expression: expr::Expr,
    schema: &DFSchemaRef,
) -> DataFusionResult<expr::Expr> {
    let expression = expression
        .transform_up(|expr| {
            if matches!(expr, expr::Expr::ScalarFunction(_)) {
                coerce_array_signature_time_arguments(expr, schema.as_ref())
            } else {
                Ok(Transformed::no(expr))
            }
        })?
        .data;
    match expression {
        expr::Expr::Case(case) => coerce_case_result_values(case, schema.as_ref()),
        // DataFusion simplifies its `coalesce` function to a CASE expression.
        expr::Expr::ScalarFunction(function) if function.name() == "coalesce" => {
            cast_nested_coalesce_arguments(function, schema.as_ref())
        }
        expression => Ok(expression),
    }
}

fn is_time_type(data_type: &DataType) -> bool {
    matches!(
        unwrap_dictionary_and_ree(data_type),
        DataType::Time32(_) | DataType::Time64(_)
    )
}

fn coerce_case_result_values(
    mut case: expr::Case,
    schema: &DFSchema,
) -> DataFusionResult<expr::Expr> {
    // Leave values that are not typed yet, such as `grouping_id()`, to the analyzer.
    let Ok(then_fields) = case
        .when_then_expr
        .iter()
        .map(|(_, then)| then.to_field(schema).map(|(_, field)| field))
        .collect::<DataFusionResult<Vec<_>>>()
    else {
        return Ok(expr::Expr::Case(case));
    };
    let Ok(else_field) = case
        .else_expr
        .as_ref()
        .map(|value| value.to_field(schema).map(|(_, field)| field))
        .transpose()
    else {
        return Ok(expr::Expr::Case(case));
    };
    let then_types = then_fields
        .iter()
        .map(|field| field.data_type().clone())
        .collect::<Vec<_>>();
    let else_type = else_field.as_ref().map(|field| field.data_type().clone());
    // The analyzer reports the error if there is no common type.
    let Some(common_type) = case_result_type(&then_types, else_type.as_ref()) else {
        return Ok(expr::Expr::Case(case));
    };
    let time_peers: Vec<FieldRef> = if is_time_type(&common_type) {
        then_fields
            .iter()
            .chain(else_field.iter())
            .filter(|field| is_time_type(field.data_type()))
            .cloned()
            .collect()
    } else {
        Vec::new()
    };
    let coerce =
        |value: Box<expr::Expr>, source_field: &Field| -> DataFusionResult<Box<expr::Expr>> {
            if source_field.data_type().is_null() {
                // The analyzer casts NULL values, including parameters that are not bound yet.
                Ok(value)
            } else {
                Ok(Box::new(cast_case_result_value(
                    *value,
                    source_field,
                    &common_type,
                    &time_peers,
                    schema,
                )?))
            }
        };
    case.when_then_expr = case
        .when_then_expr
        .into_iter()
        .zip(&then_fields)
        .map(|((when, then), field)| Ok((when, coerce(then, field.as_ref())?)))
        .collect::<DataFusionResult<_>>()?;
    case.else_expr = case
        .else_expr
        .zip(else_field.as_ref())
        .map(|(value, field)| coerce(value, field.as_ref()))
        .transpose()?;

    let case_expr = expr::Expr::Case(case);
    // Upstream DataFusion's `Expr::Case::to_field` drops top-level field metadata.
    // Preserve `sail:time_precision` when the unified TIME result precision is narrower
    // than its Arrow `TimeUnit` default (e.g. `time(6)`, `time(7)`, `time(8)` on `Time64(ns)`).
    if is_time_type(&common_type) {
        let branch_fields = then_fields
            .iter()
            .chain(else_field.iter())
            .map(AsRef::as_ref)
            .collect::<Vec<_>>();
        let (_, case_field) = case_expr.to_field(schema)?;
        let unified = coerced_type_field(
            &Field::new(
                "cast",
                case_field.data_type().clone(),
                case_field.is_nullable(),
            ),
            &branch_fields,
        )?;
        if unified
            .metadata()
            .contains_key(SAIL_TIME_PRECISION_METADATA_KEY)
        {
            // Keep `case_field.data_type()` verbatim (preserving inner `RunEndEncoded` `values`
            // metadata and field attributes) so this metadata-carrying `Cast` is a zero-copy
            // no-op rather than invoking `arrow_cast` / `RunArray::try_new`.
            let target_field = Field::new(
                "cast",
                case_field.data_type().clone(),
                case_field.is_nullable(),
            )
            .with_metadata(unified.metadata().clone());
            return Ok(expr::Expr::Cast(expr::Cast::new_from_field(
                Box::new(case_expr),
                Arc::new(target_field),
            )));
        }
    }
    Ok(case_expr)
}

/// Casts the nested arguments of `coalesce` that already have the type that the analyzer
/// coerces them to. The analyzer casts the other arguments.
fn cast_nested_coalesce_arguments(
    mut function: expr::ScalarFunction,
    schema: &DFSchema,
) -> DataFusionResult<expr::Expr> {
    let Ok(data_types) = function
        .args
        .iter()
        .map(|arg| arg.get_type(schema))
        .collect::<DataFusionResult<Vec<_>>>()
    else {
        return Ok(expr::Expr::ScalarFunction(function));
    };
    let Ok(mut coerced_types) = try_type_union_resolution(&data_types) else {
        return Ok(expr::Expr::ScalarFunction(function));
    };
    if let Some(common) = coerced_types.first() {
        let sources = data_types.iter().collect::<Vec<_>>();
        let Ok(resolved) = coerce_nested_type(common.clone(), &sources) else {
            return Ok(expr::Expr::ScalarFunction(function));
        };
        coerced_types.fill(resolved);
    }
    function.args = function
        .args
        .into_iter()
        .zip(data_types.iter().zip(&coerced_types))
        .map(|(arg, (data_type, coerced_type))| {
            if data_type == coerced_type {
                cast_nested_value(arg, data_type)
            } else {
                arg
            }
        })
        .collect();
    Ok(expr::Expr::ScalarFunction(function))
}

/// Whether to compare FLOAT and integral operands as DOUBLE, like Spark ANSI. Integral
/// literals that FLOAT represents exactly compare the same either way, without casting
/// every FLOAT value.
fn widens_float_comparison(operands: &[(&expr::Expr, &DataType)]) -> bool {
    const FLOAT_EXACT: i128 = 1 << 24;
    let exact_literal = |expression: &expr::Expr| match expression {
        expr::Expr::Literal(value, _) => match value {
            ScalarValue::Int8(Some(v)) => i128::from(*v).abs() <= FLOAT_EXACT,
            ScalarValue::Int16(Some(v)) => i128::from(*v).abs() <= FLOAT_EXACT,
            ScalarValue::Int32(Some(v)) => i128::from(*v).abs() <= FLOAT_EXACT,
            ScalarValue::Int64(Some(v)) => i128::from(*v).abs() <= FLOAT_EXACT,
            _ => false,
        },
        _ => false,
    };
    !operands
        .iter()
        .all(|(expression, data_type)| match data_type {
            DataType::Float32 | DataType::Null => true,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                exact_literal(expression)
            }
            _ => false,
        })
}

/// Spark ANSI compares FLOAT with integral values as DOUBLE, including nested leaves.
/// Keep each operand's other fields intact for the existing coercion rules.
pub(in crate::resolver) fn ansi_float_comparison_types(
    data_types: &[DataType],
    case_sensitive: bool,
) -> Option<Vec<DataType>> {
    use DataType::*;
    if data_types.iter().any(|t| matches!(t, Float32))
        && data_types
            .iter()
            .any(|t| matches!(t, Int8 | Int16 | Int32 | Int64))
        && data_types.iter().all(|t| {
            matches!(t, Null | Int8 | Int16 | Int32 | Int64 | Float32 | Float64)
                || t.is_string()
                || t.is_decimal()
        })
    {
        return Some(vec![Float64; data_types.len()]);
    }
    let first = data_types.iter().find(|t| !t.is_null())?;
    match first {
        List(_) | LargeList(_) | FixedSizeList(_, _) => {
            let elements = data_types
                .iter()
                .map(|t| match t {
                    List(field) | LargeList(field) | FixedSizeList(field, _) => {
                        Some(field.data_type().clone())
                    }
                    Null => Some(Null),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?;
            let targets = ansi_float_comparison_types(&elements, case_sensitive)?;
            Some(
                data_types
                    .iter()
                    .zip(targets)
                    .map(|(t, target)| match t {
                        List(field) => {
                            List(Arc::new(field.as_ref().clone().with_data_type(target)))
                        }
                        LargeList(field) => {
                            LargeList(Arc::new(field.as_ref().clone().with_data_type(target)))
                        }
                        FixedSizeList(field, size) => FixedSizeList(
                            Arc::new(field.as_ref().clone().with_data_type(target)),
                            *size,
                        ),
                        _ => t.clone(),
                    })
                    .collect(),
            )
        }
        Struct(first_fields) => {
            if !data_types.iter().all(|t| match t {
                Struct(fields) => {
                    fields.len() == first_fields.len()
                        && fields.iter().zip(first_fields).all(|(field, first)| {
                            struct_field_names_equal(field.name(), first.name(), case_sensitive)
                        })
                }
                Null => true,
                _ => false,
            }) {
                return None;
            }
            let mut result = data_types
                .iter()
                .map(|t| match t {
                    Struct(fields) => Some(fields.to_vec()),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let mut changed = false;
            for index in 0..first_fields.len() {
                let fields = data_types
                    .iter()
                    .map(|t| match t {
                        Struct(fields) => fields[index].data_type().clone(),
                        _ => Null,
                    })
                    .collect::<Vec<_>>();
                if let Some(targets) = ansi_float_comparison_types(&fields, case_sensitive) {
                    changed = true;
                    for (fields, target) in result.iter_mut().zip(targets) {
                        if let Some(fields) = fields {
                            fields[index] =
                                Arc::new(fields[index].as_ref().clone().with_data_type(target));
                        }
                    }
                }
            }
            changed.then(|| {
                result
                    .into_iter()
                    .zip(data_types)
                    .map(|(fields, original)| {
                        fields.map_or_else(|| original.clone(), |fields| Struct(fields.into()))
                    })
                    .collect()
            })
        }
        _ => None,
    }
}

fn has_mixed_time_units(left: &DataType, right: &DataType) -> bool {
    let left = unwrap_dictionary_and_ree(left);
    let right = unwrap_dictionary_and_ree(right);
    match (left, right) {
        (
            DataType::Time32(u1) | DataType::Time64(u1),
            DataType::Time32(u2) | DataType::Time64(u2),
        ) => u1 != u2,
        (DataType::Struct(lf), DataType::Struct(rf)) if lf.len() == rf.len() => lf
            .iter()
            .zip(rf.iter())
            .any(|(l, r)| has_mixed_time_units(l.data_type(), r.data_type())),
        (
            DataType::List(l)
            | DataType::LargeList(l)
            | DataType::FixedSizeList(l, _)
            | DataType::ListView(l)
            | DataType::LargeListView(l),
            DataType::List(r)
            | DataType::LargeList(r)
            | DataType::FixedSizeList(r, _)
            | DataType::ListView(r)
            | DataType::LargeListView(r),
        ) => has_mixed_time_units(l.data_type(), r.data_type()),
        (DataType::Map(l, _), DataType::Map(r, _)) => {
            has_mixed_time_units(l.data_type(), r.data_type())
        }
        (DataType::Union(lf, _), DataType::Union(rf, _)) if lf.len() == rf.len() => lf
            .iter()
            .zip(rf.iter())
            .any(|((_, l), (_, r))| has_mixed_time_units(l.data_type(), r.data_type())),
        _ => false,
    }
}

fn coerce_comparison_pair(
    left: expr::Expr,
    right: expr::Expr,
    operator: Operator,
    schema: &DFSchemaRef,
    config: &PlanConfig,
) -> DataFusionResult<(expr::Expr, expr::Expr)> {
    let ((mut left, _), (mut right, _)) = align_comparison_inputs(
        vec![(left, schema.as_ref()), (right, schema.as_ref())],
        config.case_sensitive,
    )?
    .two()?;
    let mut left_type = left.get_type(schema.as_ref())?;
    let mut right_type = right.get_type(schema.as_ref())?;

    if config.ansi_mode
        && widens_float_comparison(&[(&left, &left_type), (&right, &right_type)])
        && let Some(targets) = ansi_float_comparison_types(
            &[left_type.clone(), right_type.clone()],
            config.case_sensitive,
        )
        && let Ok((left_target, right_target)) = targets.two()
    {
        left = pin_nested_comparison_value(left, &left_type, &left_target);
        right = pin_nested_comparison_value(right, &right_type, &right_target);
        left_type = left_target;
        right_type = right_target;
    }

    // Upstream DataFusion's `BinaryTypeCoercer` (invoked by `Projection::try_new` and
    // `Filter::try_new` before Sail's analyzer `TypeCoercion` runs) does not coerce
    // cross-unit `Time32`/`Time64` operands. Widen them here via Sail's comparison coercion.
    if has_mixed_time_units(&left_type, &right_type)
        && let Some(common_type) = comparison_coercion_with_session_timezone(
            &left_type,
            &right_type,
            Some(config.session_timezone.as_ref()),
        )
    {
        return Ok((
            pin_nested_comparison_value(left, &left_type, &common_type),
            pin_nested_comparison_value(right, &right_type, &common_type),
        ));
    }

    if !config.ansi_mode
        && config.legacy_type_coercion_datetime_to_string
        && is_ordering_comparison(operator)
    {
        if is_date_or_timestamp_ltz(&left_type) && is_string_type(&right_type) {
            let left =
                stringify_non_ansi_expression(left, &left_type, schema, &config.session_timezone)?;
            return Ok((left, right));
        }
        if is_string_type(&left_type) && is_date_or_timestamp_ltz(&right_type) {
            let right = stringify_non_ansi_expression(
                right,
                &right_type,
                schema,
                &config.session_timezone,
            )?;
            return Ok((left, right));
        }
    }

    Ok((left, right))
}

fn stringify_non_ansi_expression(
    expression: expr::Expr,
    data_type: &DataType,
    schema: &DFSchemaRef,
    session_timezone: &Arc<str>,
) -> DataFusionResult<expr::Expr> {
    let raw = unwrap_dictionary_and_ree(data_type);
    if raw.is_string() || raw == &DataType::Null {
        return Ok(expression);
    }
    if let Some(interval) = spark_interval_metadata_for_expression(&expression, schema)? {
        let metadata = interval
            .to_json()
            .map_err(|error| datafusion_common::DataFusionError::Plan(error.to_string()))?;
        return Ok(ScalarUDF::from(
            ToUtf8::new().with_timezone(Some(Arc::clone(session_timezone))),
        )
        .call(vec![expression, lit(metadata)]));
    }
    Ok(
        ScalarUDF::from(ToUtf8::new().with_timezone(Some(Arc::clone(session_timezone))))
            .call(vec![expression]),
    )
}

pub(in crate::resolver) fn spark_interval_metadata_for_expression(
    expression: &expr::Expr,
    schema: &DFSchemaRef,
) -> DataFusionResult<Option<spec::SparkIntervalMetadata>> {
    let field = expression.to_field(schema.as_ref())?.1;
    let raw_type = unwrap_dictionary_and_ree(field.data_type()).clone();
    if !matches!(
        raw_type,
        DataType::Duration(_) | DataType::Interval(IntervalUnit::YearMonth)
    ) {
        return Ok(None);
    }

    let mut combined = None::<spec::SparkIntervalMetadata>;
    expression.apply(|candidate| {
        let field = candidate.to_field(schema.as_ref())?.1;
        if unwrap_dictionary_and_ree(field.data_type()) != &raw_type {
            return Ok(TreeNodeRecursion::Jump);
        }
        let Some(value) = field_spark_interval_metadata_raw(&field) else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let candidate = spec::SparkIntervalMetadata::from_json(value)
            .map_err(|error| datafusion_common::DataFusionError::Plan(error.to_string()))?;
        combined = Some(match combined {
            None => candidate,
            Some(current) => current.wider(candidate).ok_or_else(|| {
                datafusion_common::DataFusionError::Plan(
                    "incompatible Spark interval metadata in expression".to_string(),
                )
            })?,
        });
        Ok(TreeNodeRecursion::Jump)
    })?;
    Ok(combined)
}

fn non_ansi_in_string_promotable(data_type: &DataType) -> bool {
    let raw = unwrap_dictionary_and_ree(data_type);
    raw.is_null()
        || raw.is_numeric()
        || raw.is_string()
        || (raw.is_temporal() && !matches!(raw, DataType::Interval(IntervalUnit::MonthDayNano)))
}

fn is_string_type(data_type: &DataType) -> bool {
    unwrap_dictionary_and_ree(data_type).is_string()
}

/// Coerces an IN-subquery pair whose right-hand expression belongs to a separate logical plan.
pub(super) fn coerce_in_subquery_pair(
    left: expr::Expr,
    left_schema: &DFSchemaRef,
    right: expr::Expr,
    right_schema: &DFSchemaRef,
    config: &PlanConfig,
) -> DataFusionResult<(expr::Expr, expr::Expr, bool, bool)> {
    let ((left, left_renamed), (right, right_renamed)) = align_comparison_inputs(
        vec![(left, left_schema.as_ref()), (right, right_schema.as_ref())],
        config.case_sensitive,
    )?
    .two()?;
    let left_type = &left.get_type(left_schema.as_ref())?;
    let right_type = &right.get_type(right_schema.as_ref())?;
    let targets = (config.ansi_mode
        && widens_float_comparison(&[(&left, left_type), (&right, right_type)]))
    .then(|| {
        ansi_float_comparison_types(
            &[left_type.clone(), right_type.clone()],
            config.case_sensitive,
        )
    })
    .flatten();
    let (left, right, left_type, right_type, left_numeric, right_numeric) = if let Some(targets) =
        targets
        && let Ok((left_target, right_target)) = targets.two()
    {
        let left_was_cast = matches!(left, expr::Expr::Cast(_) | expr::Expr::TryCast(_));
        let right_was_cast = matches!(right, expr::Expr::Cast(_) | expr::Expr::TryCast(_));
        let left_coerced = pin_nested_comparison_value(left, left_type, &left_target);
        let right_coerced = pin_nested_comparison_value(right, right_type, &right_target);
        let left_changed = left_type != &left_target
            || (!left_was_cast && matches!(left_coerced, expr::Expr::Cast(_)));
        let right_changed = right_type != &right_target
            || (!right_was_cast && matches!(right_coerced, expr::Expr::Cast(_)));
        (
            left_coerced,
            right_coerced,
            left_target,
            right_target,
            left_changed,
            right_changed,
        )
    } else {
        (
            left,
            right,
            left_type.clone(),
            right_type.clone(),
            false,
            false,
        )
    };
    let (left, right, left_type, right_type, left_time, right_time) =
        if (has_mixed_time_units(&left_type, &right_type)
            || is_time_type(&left_type) != is_time_type(&right_type))
            && let Some(common_type) = comparison_coercion_with_session_timezone(
                &left_type,
                &right_type,
                Some(config.session_timezone.as_ref()),
            )
        {
            let left_was_cast = matches!(left, expr::Expr::Cast(_) | expr::Expr::TryCast(_));
            let right_was_cast = matches!(right, expr::Expr::Cast(_) | expr::Expr::TryCast(_));
            let (left_coerced, right_coerced) = if is_time_type(&common_type) {
                let (_, left_field) = left.to_field(left_schema.as_ref())?;
                let (_, right_field) = right.to_field(right_schema.as_ref())?;
                let left_coerced = cast_with_coerced_time_precision(
                    left,
                    &common_type,
                    std::slice::from_ref(&right_field),
                    left_schema.as_ref(),
                )?;
                let right_coerced = cast_with_coerced_time_precision(
                    right,
                    &common_type,
                    std::slice::from_ref(&left_field),
                    right_schema.as_ref(),
                )?;
                (left_coerced, right_coerced)
            } else {
                (
                    pin_nested_comparison_value(left, &left_type, &common_type),
                    pin_nested_comparison_value(right, &right_type, &common_type),
                )
            };
            let left_changed = left_type != common_type
                || (!left_was_cast && matches!(left_coerced, expr::Expr::Cast(_)));
            let right_changed = right_type != common_type
                || (!right_was_cast && matches!(right_coerced, expr::Expr::Cast(_)));
            (
                left_coerced,
                right_coerced,
                common_type.clone(),
                common_type,
                left_changed,
                right_changed,
            )
        } else {
            (left, right, left_type, right_type, false, false)
        };
    let Some(coercion) = find_timestamp_string_in_coercion(
        &[left_type.clone(), right_type.clone()],
        config.ansi_mode,
        config.case_sensitive,
    ) else {
        return Ok((
            left,
            right,
            left_numeric || left_time || left_renamed,
            right_numeric || right_time || right_renamed,
        ));
    };

    let left_changed = left_renamed
        || left_numeric
        || left_time
        || timestamp_string_coercion_requires_rewrite(&left_type, &coercion);
    let right_changed = right_renamed
        || right_numeric
        || right_time
        || timestamp_string_coercion_requires_rewrite(&right_type, &coercion);
    let left = apply_timestamp_string_in_coercion(
        left,
        &left_type,
        &coercion,
        left_schema,
        &config.session_timezone,
        0,
    )?;
    let right = apply_timestamp_string_in_coercion(
        right,
        &right_type,
        &coercion,
        right_schema,
        &config.session_timezone,
        0,
    )?;
    Ok((left, right, left_changed, right_changed))
}

fn is_date_or_timestamp_ltz(data_type: &DataType) -> bool {
    matches!(
        unwrap_dictionary_and_ree(data_type),
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, Some(_))
    )
}

fn is_ordering_comparison(operator: Operator) -> bool {
    matches!(
        operator,
        Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
    )
}

pub(in crate::resolver) fn is_comparison(operator: Operator) -> bool {
    matches!(
        operator,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
    )
}

impl PlanResolver<'_> {
    // TODO: Construct better names for the expression (e.g. a IN (b, c)) for all functions below.

    pub(super) async fn resolve_expression_in_list(
        &self,
        expr: spec::Expr,
        list: Vec<spec::Expr>,
        negated: bool,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = Box::new(self.resolve_expression(expr, schema, state).await?);
        let list = self.resolve_expressions(list, schema, state).await?;
        let expression = coerce_comparison_predicate(
            expr::Expr::InList(expr::InList::new(expr, list, negated)),
            schema,
            &self.config,
        )?;
        Ok(NamedExpr::new(vec!["in_list".to_string()], expression))
    }

    pub(super) async fn resolve_expression_is_false(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        Ok(NamedExpr::new(
            vec!["is_false".to_string()],
            expr::Expr::IsFalse(Box::new(expr)),
        ))
    }

    pub(super) async fn resolve_expression_is_not_false(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        Ok(NamedExpr::new(
            vec!["is_not_false".to_string()],
            expr::Expr::IsNotFalse(Box::new(expr)),
        ))
    }

    pub(super) async fn resolve_expression_is_true(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        Ok(NamedExpr::new(
            vec!["is_true".to_string()],
            expr::Expr::IsTrue(Box::new(expr)),
        ))
    }

    pub(super) async fn resolve_expression_is_not_true(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        Ok(NamedExpr::new(
            vec!["is_not_true".to_string()],
            expr::Expr::IsNotTrue(Box::new(expr)),
        ))
    }

    pub(super) async fn resolve_expression_is_null(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        Ok(NamedExpr::new(
            vec!["is_null".to_string()],
            expr::Expr::IsNull(Box::new(expr)),
        ))
    }

    pub(super) async fn resolve_expression_is_not_null(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        Ok(NamedExpr::new(
            vec!["is_not_null".to_string()],
            expr::Expr::IsNotNull(Box::new(expr)),
        ))
    }

    pub(super) async fn resolve_expression_is_unknown(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        Ok(NamedExpr::new(
            vec!["is_unknown".to_string()],
            expr::Expr::IsUnknown(Box::new(expr)),
        ))
    }

    pub(super) async fn resolve_expression_is_not_unknown(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        Ok(NamedExpr::new(
            vec!["is_not_unknown".to_string()],
            expr::Expr::IsNotUnknown(Box::new(expr)),
        ))
    }

    pub(super) async fn resolve_expression_between(
        &self,
        expr: spec::Expr,
        negated: bool,
        low: spec::Expr,
        high: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        let low = self.resolve_expression(low, schema, state).await?;
        let high = self.resolve_expression(high, schema, state).await?;

        // DataFusion's BETWEEN operator has a bug, so we construct the expression manually.
        let greater_eq = coerce_comparison_predicate(
            expr::Expr::BinaryExpr(BinaryExpr::new(
                Box::new(expr.clone()),
                Operator::GtEq,
                Box::new(low),
            )),
            schema,
            &self.config,
        )?;
        let less_eq = coerce_comparison_predicate(
            expr::Expr::BinaryExpr(BinaryExpr::new(
                Box::new(expr),
                Operator::LtEq,
                Box::new(high),
            )),
            schema,
            &self.config,
        )?;
        let between_expr = expr::Expr::BinaryExpr(BinaryExpr::new(
            Box::new(greater_eq),
            Operator::And,
            Box::new(less_eq),
        ));
        let between_expr = if negated {
            expr::Expr::Not(Box::new(between_expr))
        } else {
            between_expr
        };
        Ok(NamedExpr::new(vec!["between".to_string()], between_expr))
    }

    pub(super) async fn resolve_expression_is_distinct_from(
        &self,
        left: spec::Expr,
        right: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let left = self.resolve_expression(left, schema, state).await?;
        let right = self.resolve_expression(right, schema, state).await?;
        let expression = coerce_comparison_predicate(
            expr::Expr::BinaryExpr(BinaryExpr {
                left: Box::new(left),
                op: Operator::IsDistinctFrom,
                right: Box::new(right),
            }),
            schema,
            &self.config,
        )?;
        let expression = expr::Expr::IsTrue(Box::new(expression));
        Ok(NamedExpr::new(
            vec!["is_distinct_from".to_string()],
            expression,
        ))
    }

    pub(super) async fn resolve_expression_is_not_distinct_from(
        &self,
        left: spec::Expr,
        right: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let left = self.resolve_expression(left, schema, state).await?;
        let right = self.resolve_expression(right, schema, state).await?;
        let expression = coerce_comparison_predicate(
            expr::Expr::BinaryExpr(BinaryExpr {
                left: Box::new(left),
                op: Operator::IsNotDistinctFrom,
                right: Box::new(right),
            }),
            schema,
            &self.config,
        )?;
        let expression = expr::Expr::IsTrue(Box::new(expression));
        Ok(NamedExpr::new(
            vec!["is_not_distinct_from".to_string()],
            expression,
        ))
    }

    pub(super) async fn resolve_expression_similar_to(
        &self,
        expr: spec::Expr,
        pattern: spec::Expr,
        negated: bool,
        escape_char: Option<char>,
        case_insensitive: bool,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let expr = self.resolve_expression(expr, schema, state).await?;
        let pattern = self.resolve_expression(pattern, schema, state).await?;
        Ok(NamedExpr::new(
            vec!["similar_to".to_string()],
            expr::Expr::SimilarTo(expr::Like::new(
                negated,
                Box::new(expr),
                Box::new(pattern),
                escape_char,
                case_insensitive,
            )),
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use datafusion::arrow::compute::can_cast_types;
    use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema};
    use datafusion_common::{DFSchema, DFSchemaRef, Result, ScalarValue, internal_err};
    use datafusion_expr::{Expr, ExprSchemable, ScalarUDF, col, lit, when};
    use sail_function::scalar::conditional::coalesce::CoalesceFunc;
    use sail_logical_optimizer::type_coercion::case_result_type;

    use super::coerce_conditional_values;

    fn schema(fields: Vec<Field>) -> Result<DFSchemaRef> {
        let fields = std::iter::once(Field::new("c", DataType::Boolean, true)).chain(fields);
        Ok(Arc::new(DFSchema::try_from(Schema::new(
            fields.collect::<Vec<_>>(),
        ))?))
    }

    fn values(case: &Expr) -> Result<Vec<&Expr>> {
        let Expr::Case(case) = case else {
            return internal_err!("not a CASE expression: {case}");
        };
        Ok(case
            .when_then_expr
            .iter()
            .map(|(_, then)| then.as_ref())
            .chain(case.else_expr.as_deref())
            .collect())
    }

    fn list(field: Field) -> DataType {
        DataType::List(Arc::new(field))
    }

    #[test]
    fn case_result_values_have_the_common_type() -> Result<()> {
        let item = |data_type: DataType, nullable: bool| Field::new_list_field(data_type, nullable);
        let types = [
            DataType::Int8,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Int64,
            DataType::Float16,
            DataType::Float32,
            DataType::Decimal32(9, 2),
            DataType::Decimal64(18, 4),
            DataType::Decimal128(38, 0),
            DataType::Decimal256(50, 2),
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Utf8View,
            DataType::Date32,
            list(item(DataType::Int32, false)),
            list(item(DataType::Int32, true)),
            list(item(DataType::Int64, true)),
            DataType::LargeList(Arc::new(item(DataType::Int32, false))),
            DataType::LargeList(Arc::new(item(DataType::Int32, true))),
            DataType::FixedSizeList(Arc::new(item(DataType::Int32, false)), 2),
            DataType::FixedSizeList(Arc::new(item(DataType::Int32, true)), 2),
            DataType::Struct(Fields::from(vec![Field::new("n", DataType::Int32, false)])),
            DataType::Struct(Fields::from(vec![Field::new("n", DataType::Int64, true)])),
        ];
        let schema = schema(
            types
                .iter()
                .enumerate()
                .map(|(i, data_type)| Field::new(format!("v{i}"), data_type.clone(), true))
                .collect(),
        )?;
        for (i, first) in types.iter().enumerate() {
            for (j, second) in types.iter().enumerate() {
                let case = when(col("c"), col(format!("v{i}"))).otherwise(col(format!("v{j}")))?;
                let Some(common_type) = case_result_type(std::slice::from_ref(first), Some(second))
                else {
                    // The analyzer reports the error for values without a common type.
                    assert_eq!(coerce_conditional_values(case.clone(), &schema)?, case);
                    continue;
                };
                if !can_cast_types(first, &common_type) || !can_cast_types(second, &common_type) {
                    // The analyzer reports the same error for values that cannot be cast.
                    assert!(coerce_conditional_values(case, &schema).is_err());
                    continue;
                }
                let case = coerce_conditional_values(case, &schema)?;
                assert_eq!(
                    case.get_type(schema.as_ref())?,
                    common_type,
                    "{first} and {second}"
                );
                for (value, data_type) in values(&case)?.into_iter().zip([first, second]) {
                    assert_eq!(value.get_type(schema.as_ref())?, common_type);
                    let cast = *data_type != common_type || common_type.is_nested();
                    assert_eq!(matches!(value, Expr::Cast(_)), cast, "{value}");
                }
                assert_eq!(coerce_conditional_values(case.clone(), &schema)?, case);
            }
        }
        Ok(())
    }

    #[test]
    fn case_result_values_keep_nested_field_metadata() -> Result<()> {
        let metadata =
            HashMap::from([("ARROW:extension:name".to_string(), "custom.ext".to_string())]);
        let fields = |n: DataType| {
            Fields::from(vec![
                Field::new("v", DataType::Int32, true).with_metadata(metadata.clone()),
                Field::new("n", n, true),
            ])
        };
        let schema = schema(vec![
            Field::new(
                "a",
                list(Field::new_list_field(
                    DataType::Struct(fields(DataType::Int32)),
                    false,
                )),
                true,
            ),
            Field::new(
                "b",
                list(Field::new_list_field(
                    DataType::Struct(fields(DataType::Int64)),
                    true,
                )),
                true,
            ),
        ])?;
        let case =
            coerce_conditional_values(when(col("c"), col("a")).otherwise(col("b"))?, &schema)?;
        let DataType::List(item) = case.get_type(schema.as_ref())? else {
            return internal_err!("not a list");
        };
        assert!(item.is_nullable());
        let DataType::Struct(fields) = item.data_type() else {
            return internal_err!("not a struct");
        };
        assert_eq!(fields[0].metadata(), &metadata);
        assert_eq!(fields[1].data_type(), &DataType::Int64);
        // NULL values are cast to the common type by the analyzer.
        let case = when(col("c"), lit(ScalarValue::Null)).otherwise(col("b"))?;
        let case = coerce_conditional_values(case, &schema)?;
        assert_eq!(values(&case)?[0], &lit(ScalarValue::Null));
        Ok(())
    }

    #[test]
    fn coalesce_nested_arguments_of_the_coerced_type_are_cast() -> Result<()> {
        let item = |nullable: bool| Field::new_list_field(DataType::Int32, nullable);
        let schema = schema(vec![
            Field::new("a", list(item(true)), true),
            Field::new("b", list(item(true)), true),
            Field::new("c2", list(item(false)), true),
            Field::new("d", DataType::Int32, true),
        ])?;
        let arguments = |expr: &Expr| match expr {
            Expr::ScalarFunction(function) => Ok(function.args.clone()),
            _ => internal_err!("not a function: {expr}"),
        };
        let expr = ScalarUDF::from(CoalesceFunc::new()).call(vec![col("a"), col("b"), col("c2")]);
        let expr = coerce_conditional_values(expr, &schema)?;
        let args = arguments(&expr)?;
        // The analyzer casts the argument whose type differs from the coerced type.
        assert!(matches!(args[0], Expr::Cast(_)));
        assert!(matches!(args[1], Expr::Cast(_)));
        assert_eq!(args[2], col("c2"));
        assert_eq!(coerce_conditional_values(expr.clone(), &schema)?, expr);
        let expr = ScalarUDF::from(CoalesceFunc::new()).call(vec![col("d"), lit(1)]);
        assert_eq!(coerce_conditional_values(expr.clone(), &schema)?, expr);
        Ok(())
    }
}
