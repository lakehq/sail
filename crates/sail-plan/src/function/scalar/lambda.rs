// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, LazyLock};

use datafusion_common::arrow::compute::can_cast_types;
use datafusion_common::arrow::datatypes::{DataType, Field, FieldRef, Fields, TimeUnit};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion, TreeNodeRewriter};
use datafusion_common::{DFSchema, DFSchemaRef, ScalarValue, plan_err};
use datafusion_expr::expr::{HigherOrderFunction, Lambda, LambdaVariable};
use datafusion_expr::{
    ExprSchemable, HigherOrderUDF, LambdaParametersProgress, ScalarUDF, ValueOrLambda, cast, expr,
    lit,
};
use sail_common_datafusion::data_type::equals_structurally_ignore_nullability;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::metadata::{
    TYPE_METADATA_KEYS, cast_with_type_metadata, field_with_type_metadata,
    fields_equal_logical_type_structurally,
};
use sail_common_datafusion::session::plan::PlanService;
use sail_common_datafusion::type_coercion::binary_type_coercion::set_operation_coercion;
use sail_common_datafusion::udf::maybe_preserve_top_level_type_metadata;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::array::array_aggregate::{ArrayAggregate, accumulator_field};
use sail_function::scalar::array::array_exists::ArrayExists;
use sail_function::scalar::array::array_filter::ArrayFilter;
use sail_function::scalar::array::array_forall::ArrayForall;
use sail_function::scalar::array::array_sort::ArraySort;
use sail_function::scalar::array::array_transform::ArrayTransform;
use sail_function::scalar::array::array_zip_with::ArrayZipWith;
use sail_function::scalar::conversion::to_string::ToUtf8;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::cast_timestamp_ntz_to_ltz;
use sail_function::scalar::map::map_filter::MapFilter;
use sail_function::scalar::map::map_zip_with::MapZipWith;
use sail_function::scalar::map::transform_keys::TransformKeys;
use sail_function::scalar::map::transform_values::TransformValues;
use sail_function::scalar::map::utils::map_type_from_key_value_types;
use sail_logical_optimizer::type_coercion::TypeCoercionRewriter;

use super::array::df_array_sort;
use crate::config::MapKeyDedupPolicy;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionInput};

static SPARK_ARRAY_FILTER_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArrayFilter::new())));

static SPARK_MAP_FILTER_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(MapFilter::new())));

static SPARK_TRANSFORM_VALUES_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(TransformValues::new())));

/// Only used to type lambda parameters, which do not depend on the duplicate-key
/// policy. The instance that evaluates the function carries the policy resolved
/// from the session config, so it is built per call in [`transform_keys`].
static SPARK_TRANSFORM_KEYS_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(TransformKeys::new(false))));

static SPARK_ARRAY_AGGREGATE_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArrayAggregate::new())));

static SPARK_ARRAY_AGGREGATE_ELEMENT_FIRST_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| {
        Arc::new(HigherOrderUDF::new_from_impl(
            ArrayAggregate::new_element_first(),
        ))
    });

static SPARK_ARRAY_FILTER_INDEX_FIRST_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArrayFilter::new_index_first())));

static SPARK_ARRAY_EXISTS_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArrayExists::new())));

static SPARK_ARRAY_FORALL_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArrayForall::new())));

static SPARK_ARRAY_TRANSFORM_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArrayTransform::new())));

static SPARK_ARRAY_TRANSFORM_INDEX_FIRST_UDF: LazyLock<Arc<HigherOrderUDF>> = LazyLock::new(|| {
    Arc::new(HigherOrderUDF::new_from_impl(
        ArrayTransform::new_index_first(),
    ))
});

static SPARK_ARRAY_SORT_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArraySort::new())));

static SPARK_ARRAY_SORT_SWAPPED_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArraySort::new_swapped())));

static SPARK_ARRAY_ZIP_WITH_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ArrayZipWith::new())));

pub(crate) fn is_higher_order_function(name: &str) -> bool {
    matches!(
        name.trim().to_lowercase().as_str(),
        "aggregate"
            | "reduce"
            | "filter"
            | "map_filter"
            | "map_zip_with"
            | "transform"
            | "transform_keys"
            | "transform_values"
            | "exists"
            | "forall"
            | "array_sort"
            | "zip_with"
    )
}

/// Returns the lambda parameter fields of a built-in higher-order function, one
/// set per lambda argument, given the fields of its arguments (`None` for the
/// lambda arguments themselves). Used by the resolver to type lambda variables
/// before resolving lambda bodies.
pub(crate) fn get_lambda_parameters(
    function_name: &str,
    fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
    ansi_mode: bool,
    session_timezone: &str,
) -> PlanResult<Vec<Vec<FieldRef>>> {
    let normalized_function_name = function_name.trim().to_lowercase();
    let map_zip_with_udf = Arc::new(HigherOrderUDF::new_from_impl(MapZipWith::new(
        ansi_mode,
        Arc::from(session_timezone),
    )));
    let udf: &Arc<HigherOrderUDF> = match normalized_function_name.as_str() {
        "aggregate" | "reduce" => &SPARK_ARRAY_AGGREGATE_UDF,
        "filter" => &SPARK_ARRAY_FILTER_UDF,
        "map_filter" => &SPARK_MAP_FILTER_UDF,
        "map_zip_with" => &map_zip_with_udf,
        "transform_keys" => &SPARK_TRANSFORM_KEYS_UDF,
        "transform_values" => &SPARK_TRANSFORM_VALUES_UDF,
        "transform" => &SPARK_ARRAY_TRANSFORM_UDF,
        "exists" => &SPARK_ARRAY_EXISTS_UDF,
        "forall" => &SPARK_ARRAY_FORALL_UDF,
        "array_sort" => &SPARK_ARRAY_SORT_UDF,
        "zip_with" => &SPARK_ARRAY_ZIP_WITH_UDF,
        other => {
            return Err(PlanError::internal(format!(
                "not a higher-order function: {other}"
            )));
        }
    };
    match udf.lambda_parameters(0, fields)? {
        LambdaParametersProgress::Complete(params) => Ok(params),
        LambdaParametersProgress::Partial(_) => Err(PlanError::internal(format!(
            "unresolved lambda parameters for function: {function_name}"
        ))),
    }
}

/// Returns whether the lambda body references the given lambda parameter,
/// ignoring occurrences shadowed by a nested lambda that redeclares it.
fn lambda_body_uses_param(body: &expr::Expr, param: &str) -> PlanResult<bool> {
    let mut found = false;
    body.apply(|e| {
        Ok(match e {
            expr::Expr::Lambda(inner) if inner.params.iter().any(|p| p == param) => {
                TreeNodeRecursion::Jump
            }
            expr::Expr::LambdaVariable(variable) if variable.name == param => {
                found = true;
                TreeNodeRecursion::Stop
            }
            _ => TreeNodeRecursion::Continue,
        })
    })?;
    Ok(found)
}

pub(super) fn lambda_with_fresh_parameter(body: expr::Expr, base: &str) -> PlanResult<expr::Expr> {
    let mut parameter = base.to_owned();
    while lambda_body_uses_param(&body, &parameter)? {
        parameter.push('_');
    }
    Ok(expr::Expr::Lambda(Lambda::new(vec![parameter], body)))
}

/// Builds a `(array, lambda)` higher-order function expression supporting Spark's
/// optional 0-based index parameter `(x, i) -> ...`.
///
/// The physical lambda evaluation batch contains all declared parameters, while
/// the body is projected to the columns it actually uses; the two only line up
/// when the used parameters form a prefix of the declared ones. An index-only
/// lambda `(x, i) -> p(i)` is therefore rewritten to `i -> p(i)` over the
/// `udf_index_first` instance, whose lambda parameters are `[index, element]`.
fn array_lambda_with_index(
    name: &str,
    input: ScalarFunctionInput,
    udf: &LazyLock<Arc<HigherOrderUDF>>,
    udf_index_first: &LazyLock<Arc<HigherOrderUDF>>,
) -> PlanResult<expr::Expr> {
    let (array, lambda) = input.arguments.two()?;
    let (func, lambda) = match lambda {
        expr::Expr::Lambda(lambda) if lambda.params.len() > 2 => {
            return Err(PlanError::AnalysisError(format!(
                "`{name}` expects a lambda function with 1 or 2 parameters, got {}",
                lambda.params.len()
            )));
        }
        expr::Expr::Lambda(lambda)
            if lambda.params.len() == 2
                && !lambda_body_uses_param(&lambda.body, &lambda.params[0])?
                && lambda_body_uses_param(&lambda.body, &lambda.params[1])? =>
        {
            let Lambda { params, body } = lambda;
            let (_element, index) = params.two()?;
            (
                Arc::clone(udf_index_first),
                expr::Expr::Lambda(Lambda {
                    params: vec![index],
                    body,
                }),
            )
        }
        lambda => (Arc::clone(udf), lambda),
    };
    Ok(expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![array, lambda],
    )))
}

fn filter(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    array_lambda_with_index(
        "filter",
        input,
        &SPARK_ARRAY_FILTER_UDF,
        &SPARK_ARRAY_FILTER_INDEX_FIRST_UDF,
    )
}

fn map_filter(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    // TODO: Defer shared literal-zero division validation so NullType operands
    // containing 1 / 0 can reach the coercions below (see the sail-bug tests).
    let (mut map, predicate) = input.arguments.two()?;
    // Spark binds an ordinary expression as a hidden lambda whose parameters
    // are unused. Avoid capturing variables from any enclosing lambda.
    let mut predicate = if matches!(predicate, expr::Expr::Lambda(_)) {
        predicate
    } else {
        // Spark coerces a null map only when the predicate is already resolved.
        // An explicit lambda remains unresolved and must still reject this input.
        if map.get_type(input.function_context.schema)? == DataType::Null {
            validate_map_filter_null_expr(&map, input.function_context.schema)?;
            map = lit(ScalarValue::try_new_null(&map_type_from_key_value_types(
                &DataType::Null,
                &DataType::Null,
            ))?);
        }
        let mut params = Vec::with_capacity(2);
        for base in ["__map_key", "__map_value"] {
            let mut name = base.to_string();
            while lambda_body_uses_param(&predicate, &name)? {
                name.push('_');
            }
            params.push(name);
        }
        expr::Expr::Lambda(Lambda::new(params, predicate))
    };
    expect_lambda_arity("map_filter", &predicate, 2)?;
    if let expr::Expr::Lambda(lambda) = &mut predicate
        && lambda.body.get_type(input.function_context.schema)? == DataType::Null
    {
        // Preserve validation of lambdas outside higher-order function arguments.
        let has_bare_lambda = matches!(lambda.body.as_ref(), expr::Expr::Lambda(_))
            || lambda.body.exists(|expression| {
                if matches!(expression, expr::Expr::HigherOrderFunction(_)) {
                    return Ok(false);
                }
                let mut has_lambda_child = false;
                expression.apply_children(|child| {
                    has_lambda_child |= matches!(child, expr::Expr::Lambda(_));
                    Ok(TreeNodeRecursion::Continue)
                })?;
                Ok(has_lambda_child)
            })?;
        if !has_bare_lambda {
            validate_map_filter_null_expr(&lambda.body, input.function_context.schema)?;
            // Spark replaces NullType predicates with Boolean NULL before evaluation.
            *lambda.body = lit(ScalarValue::Boolean(None));
        }
    }
    Ok(expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::clone(&SPARK_MAP_FILTER_UDF),
        vec![map, predicate],
    )))
}

/// Binds the arguments of a map higher-order function that takes one lambda
/// over each `(key, value)` entry, such as `transform_keys` and `transform_values`.
fn bind_map_entry_function(
    name: &str,
    mut map: expr::Expr,
    function: expr::Expr,
    schema: &DFSchema,
) -> PlanResult<(expr::Expr, expr::Expr)> {
    // Spark binds an ordinary expression as a hidden lambda whose parameters
    // are unused. Avoid capturing variables from any enclosing lambda.
    let function = if matches!(function, expr::Expr::Lambda(_)) {
        function
    } else {
        // Spark coerces a null map only when the function is already resolved.
        // An explicit lambda remains unresolved and must still reject this input.
        if map.get_type(schema)? == DataType::Null {
            validate_map_filter_null_expr(&map, schema)?;
            map = lit(ScalarValue::try_new_null(&map_type_from_key_value_types(
                &DataType::Null,
                &DataType::Null,
            ))?);
        }
        let mut params = Vec::with_capacity(2);
        for base in ["__map_key", "__map_value"] {
            let mut name = base.to_string();
            while lambda_body_uses_param(&function, &name)? {
                name.push('_');
            }
            params.push(name);
        }
        expr::Expr::Lambda(Lambda::new(params, function))
    };
    expect_lambda_arity(name, &function, 2)?;
    Ok((map, function))
}

fn preserve_hof_list_lambda_metadata(
    hof_expr: expr::Expr,
    lambda_expr: &expr::Expr,
    schema: &DFSchema,
) -> expr::Expr {
    let expr::Expr::Lambda(Lambda { body, .. }) = lambda_expr else {
        return hof_expr;
    };
    let (Ok((_, hof_field)), Ok((_, body_field))) =
        (hof_expr.to_field(schema), body.to_field(schema))
    else {
        return hof_expr;
    };
    if !TYPE_METADATA_KEYS
        .iter()
        .any(|&key| body_field.metadata().contains_key(key))
    {
        return hof_expr;
    }
    let target_dt = match hof_field.data_type() {
        DataType::List(elem) => {
            let new_elem = Arc::new(field_with_type_metadata(
                elem.name(),
                body_field.as_ref(),
                elem.is_nullable(),
            ));
            if &new_elem == elem {
                return hof_expr;
            }
            DataType::List(new_elem)
        }
        DataType::LargeList(elem) => {
            let new_elem = Arc::new(field_with_type_metadata(
                elem.name(),
                body_field.as_ref(),
                elem.is_nullable(),
            ));
            if &new_elem == elem {
                return hof_expr;
            }
            DataType::LargeList(new_elem)
        }
        _ => return hof_expr,
    };
    cast(hof_expr, target_dt)
}

fn preserve_hof_map_lambda_metadata(
    hof_expr: expr::Expr,
    lambda_expr: &expr::Expr,
    schema: &DFSchema,
    update_key: bool,
) -> expr::Expr {
    let expr::Expr::Lambda(Lambda { body, .. }) = lambda_expr else {
        return hof_expr;
    };
    let (Ok((_, hof_field)), Ok((_, body_field))) =
        (hof_expr.to_field(schema), body.to_field(schema))
    else {
        return hof_expr;
    };
    if !TYPE_METADATA_KEYS
        .iter()
        .any(|&key| body_field.metadata().contains_key(key))
    {
        return hof_expr;
    }
    let DataType::Map(entries, sorted) = hof_field.data_type() else {
        return hof_expr;
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return hof_expr;
    };
    let (Some(key), Some(value)) = (fields.first(), fields.get(1)) else {
        return hof_expr;
    };
    let (new_key, new_value) = if update_key {
        let updated = Arc::new(field_with_type_metadata(
            key.name(),
            body_field.as_ref(),
            false,
        ));
        if &updated == key {
            return hof_expr;
        }
        (updated, Arc::clone(value))
    } else {
        let updated = Arc::new(field_with_type_metadata(
            value.name(),
            body_field.as_ref(),
            value.is_nullable(),
        ));
        if &updated == value {
            return hof_expr;
        }
        (Arc::clone(key), updated)
    };
    let new_entries = Arc::new(
        entries
            .as_ref()
            .clone()
            .with_data_type(DataType::Struct(Fields::from(vec![new_key, new_value]))),
    );
    cast(hof_expr, DataType::Map(new_entries, *sorted))
}

fn transform_values(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (map, function) = input.arguments.two()?;
    let (map, function) = bind_map_entry_function("transform_values", map, function, schema)?;
    let hof = expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::clone(&SPARK_TRANSFORM_VALUES_UDF),
        vec![map, function.clone()],
    ));
    Ok(preserve_hof_map_lambda_metadata(
        hof, &function, schema, false,
    ))
}

fn transform_keys(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let last_value_wins =
        input.function_context.plan_config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
    let (map, function) = input.arguments.two()?;
    let (map, function) = bind_map_entry_function("transform_keys", map, function, schema)?;
    let hof = expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(TransformKeys::new(
            last_value_wins,
        ))),
        vec![map, function.clone()],
    ));
    Ok(preserve_hof_map_lambda_metadata(
        hof, &function, schema, true,
    ))
}

fn validate_map_filter_null_expr(expression: &expr::Expr, schema: &DFSchema) -> PlanResult<()> {
    let mut rewriter = TypeCoercionRewriter::new(schema);
    expression.clone().transform_up(|expression| {
        // Spark may discard a nested higher-order function before checking its
        // return type. Only run coercion when its input fields can be inferred.
        let mut inputs_resolved = true;
        expression.apply_children(|child| {
            let child = match child {
                expr::Expr::Lambda(lambda) => lambda.body.as_ref(),
                child => child,
            };
            inputs_resolved &= child.to_field(schema).is_ok();
            Ok(TreeNodeRecursion::Continue)
        })?;
        if inputs_resolved {
            // Type coercion does not validate explicit casts. Preserve their
            // type errors before replacing a NullType operand with a literal.
            if let expr::Expr::Cast(expr::Cast { expr, field })
            | expr::Expr::TryCast(expr::TryCast { expr, field }) = &expression
            {
                let from = expr.get_type(schema)?;
                if !can_cast_types(&from, field.data_type()) {
                    return plan_err!("cannot cast {from} to {}", field.data_type());
                }
            }
            rewriter.f_up(expression)
        } else {
            Ok(Transformed::no(expression))
        }
    })?;
    Ok(())
}

fn transform(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let lambda_arg = input.arguments.get(1).cloned();
    let hof = array_lambda_with_index(
        "transform",
        input,
        &SPARK_ARRAY_TRANSFORM_UDF,
        &SPARK_ARRAY_TRANSFORM_INDEX_FIRST_UDF,
    )?;
    Ok(match lambda_arg {
        Some(ref lambda) => preserve_hof_list_lambda_metadata(hof, lambda, schema),
        None => hof,
    })
}

fn exists(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let (array, lambda) = input.arguments.two()?;
    Ok(expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::clone(&SPARK_ARRAY_EXISTS_UDF),
        vec![array, lambda],
    )))
}

fn forall(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let (array, lambda) = input.arguments.two()?;
    Ok(expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::clone(&SPARK_ARRAY_FORALL_UDF),
        vec![array, lambda],
    )))
}

/// Enforces the exact lambda arity Spark requires for a higher-order function
/// argument, but only on a direct `Expr::Lambda` match.
///
/// The UDF binding only rejects lambdas with too many parameters, so a `merge`
/// lambda with fewer than 2 parameters would otherwise bind silently to a prefix
/// and return a wrong result instead of erroring like Spark
/// (`INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH`).
///
/// Direct expr matching is unreliable for aliased or otherwise-wrapped lambdas,
/// so anything that is not a bare `Expr::Lambda` falls back to the lenient path
/// (no arity check here) until expr matching is improved more broadly.
fn expect_lambda_arity(role: &str, expr: &expr::Expr, arity: usize) -> PlanResult<()> {
    if let expr::Expr::Lambda(lambda) = expr
        && lambda.params.len() != arity
    {
        // Mirrors Spark's `INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH`
        // wording, naming no function (`aggregate`/`reduce` share this builder).
        return Err(PlanError::AnalysisError(format!(
            "Invalid lambda function call. The {role} lambda function expects {arity} arguments, but got {}",
            lambda.params.len()
        )));
    }
    Ok(())
}

fn bind_zip_function(
    name: &str,
    mut left: expr::Expr,
    mut right: expr::Expr,
    mut function: expr::Expr,
    schema: &DFSchemaRef,
    parameter_names: &[&str],
    null_input_type: DataType,
) -> PlanResult<(expr::Expr, expr::Expr, expr::Expr)> {
    if !matches!(&function, expr::Expr::Lambda(_)) {
        for input in [&mut left, &mut right] {
            if input.get_type(schema.as_ref())? == DataType::Null {
                validate_map_filter_null_expr(input, schema)?;
                *input = lit(ScalarValue::try_new_null(&null_input_type)?);
            }
        }
        let params = parameter_names
            .iter()
            .map(|base| {
                let mut parameter = (*base).to_owned();
                while lambda_body_uses_param(&function, &parameter)? {
                    parameter.push('_');
                }
                Ok(parameter)
            })
            .collect::<PlanResult<Vec<_>>>()?;
        function = expr::Expr::Lambda(Lambda::new(params, function));
    }
    expect_lambda_arity(name, &function, parameter_names.len())?;
    Ok((left, right, function))
}

fn untyped_null_array_type() -> DataType {
    DataType::List(Arc::new(Field::new_list_field(DataType::Null, true)))
}

fn resolve_coerced_aggregate_field(expr: &expr::Expr, schema: &DFSchema) -> PlanResult<FieldRef> {
    let mut rewriter = TypeCoercionRewriter::new(schema);
    let coerced = expr
        .clone()
        .rewrite(&mut rewriter)
        .map(|t| t.data)
        .unwrap_or_else(|_| expr.clone());
    Ok(coerced.to_field(schema)?.1)
}

fn format_aggregate_field_type(field: &Field, ctx: &datafusion::prelude::SessionContext) -> String {
    ctx.extension::<PlanService>()
        .ok()
        .and_then(|service| service.plan_formatter().field_to_simple_string(field).ok())
        .unwrap_or_else(|| field.data_type().to_string())
}

fn aggregate(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let args = input.arguments;
    let (array, zero, merge, finish) = match args.len() {
        3 => {
            let (array, zero, merge) = args.three()?;
            let acc = match &merge {
                expr::Expr::Lambda(lambda) => lambda
                    .params
                    .first()
                    .cloned()
                    .unwrap_or_else(|| "acc".to_string()),
                _ => "acc".to_string(),
            };
            let zero_field = resolve_coerced_aggregate_field(&zero, schema)?;
            let finish_field = accumulator_field(acc.clone(), &zero_field);
            let mut finish_body = expr::Expr::LambdaVariable(LambdaVariable::new(
                acc.clone(),
                Some(Arc::clone(&finish_field)),
            ));
            if TYPE_METADATA_KEYS
                .iter()
                .any(|&key| finish_field.metadata().contains_key(key))
            {
                finish_body = cast_with_type_metadata(finish_body, finish_field.as_ref());
            }
            let finish = expr::Expr::Lambda(Lambda::new(vec![acc], finish_body));
            (array, zero, merge, finish)
        }
        4 => args.four()?,
        n => {
            return Err(PlanError::AnalysisError(format!(
                "`aggregate` expects 3 or 4 arguments, got {n}"
            )));
        }
    };
    expect_lambda_arity("merge", &merge, 2)?;
    expect_lambda_arity("finish", &finish, 1)?;
    if let expr::Expr::Lambda(ref merge_lambda) = merge
        && let (Ok(zero_field), Ok(merge_field)) = (
            resolve_coerced_aggregate_field(&zero, schema),
            resolve_coerced_aggregate_field(&merge_lambda.body, schema),
        )
        && equals_structurally_ignore_nullability(zero_field.data_type(), merge_field.data_type())
        && !fields_equal_logical_type_structurally(&zero_field, &merge_field)
    {
        let ctx = input.function_context.session_context;
        let merge_ty = format_aggregate_field_type(&merge_field, ctx);
        let zero_ty = format_aggregate_field_type(&zero_field, ctx);
        return Err(PlanError::AnalysisError(format!(
            "aggregate merge lambda result type must match zero value type, got {merge_ty} and {zero_ty}"
        )));
    }
    let (func, merge) = match merge {
        expr::Expr::Lambda(lambda)
            if lambda.params.len() == 2
                && !lambda_body_uses_param(&lambda.body, &lambda.params[0])?
                && lambda_body_uses_param(&lambda.body, &lambda.params[1])? =>
        {
            let Lambda { params, body } = lambda;
            let (_acc, element) = params.two()?;
            (
                Arc::clone(&SPARK_ARRAY_AGGREGATE_ELEMENT_FIRST_UDF),
                expr::Expr::Lambda(Lambda {
                    params: vec![element],
                    body,
                }),
            )
        }
        merge => (Arc::clone(&SPARK_ARRAY_AGGREGATE_UDF), merge),
    };
    let finish_body_field = match &finish {
        expr::Expr::Lambda(Lambda { body, .. }) => body
            .to_field(input.function_context.schema)
            .ok()
            .map(|(_, f)| f),
        _ => None,
    };
    let hof = expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![array, zero, merge, finish],
    ));
    if let Some(body_field) = finish_body_field
        && TYPE_METADATA_KEYS
            .iter()
            .any(|&key| body_field.metadata().contains_key(key))
    {
        let dt = body_field.data_type().clone();
        return Ok(maybe_preserve_top_level_type_metadata(
            hof,
            &[body_field],
            &dt,
        )?);
    }
    Ok(hof)
}

/// Spark's array_sort always puts NULLs last, regardless of sort direction
/// https://spark.apache.org/docs/latest/api/sql/index.html#array_sort
fn array_sort_spark(array: expr::Expr, asc: expr::Expr) -> PlanResult<expr::Expr> {
    let (sort, nulls) = match asc {
        expr::Expr::Literal(ScalarValue::Boolean(Some(true)), _metadata) => (
            lit(ScalarValue::Utf8(Some("ASC".to_string()))),
            lit(ScalarValue::Utf8(Some("NULLS LAST".to_string()))),
        ),
        expr::Expr::Literal(ScalarValue::Boolean(Some(false)), _metadata) => (
            lit(ScalarValue::Utf8(Some("DESC".to_string()))),
            lit(ScalarValue::Utf8(Some("NULLS LAST".to_string()))),
        ),
        _ => {
            return Err(PlanError::invalid(format!(
                "Invalid asc value for array_sort_spark: {asc}"
            )));
        }
    };
    Ok(df_array_sort(array, sort, nulls))
}

/// Builds `array_sort(array)` (no comparator) and the comparator form
/// `array_sort(array, (left, right) -> int)`.
///
/// Expectations (a 2-parameter comparator, plus the swapped rewrite below) are
/// only enforced on a direct `Expr::Lambda` match; any other shape (e.g. an
/// aliased or otherwise wrapped expression) is passed through to the UDF
/// unchanged rather than rejected, mirroring `aggregate`/`array_lambda_with_index`.
///
/// The physical lambda evaluation batch contains all declared parameters while
/// the body is projected to the columns it actually uses; the two only line up
/// when the used parameters form a prefix of the declared ones. A comparator that
/// uses only its second parameter (`(l, r) -> f(r)`, `l` unused) is therefore
/// rewritten to `r -> f(r)` over the `SPARK_ARRAY_SORT_SWAPPED_UDF` instance,
/// which feeds the lambda the columns in `[right, left]` order. This mirrors the
/// index-first rewrite in [`array_lambda_with_index`].
fn array_sort(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let (array, rest) = input.arguments.at_least_one()?;

    if rest.is_empty() {
        // array_sort(array) without lambda - ascending order, NULLs last (Spark behavior).
        return array_sort_spark(array, lit(true));
    }

    let comparator = rest.one()?;
    let (func, comparator) = match comparator {
        expr::Expr::Lambda(lambda) if lambda.params.len() != 2 => {
            return Err(PlanError::AnalysisError(format!(
                "`array_sort` expects a comparator lambda with 2 parameters, got {}",
                lambda.params.len()
            )));
        }
        expr::Expr::Lambda(lambda)
            if !lambda_body_uses_param(&lambda.body, &lambda.params[0])?
                && lambda_body_uses_param(&lambda.body, &lambda.params[1])? =>
        {
            let Lambda { params, body } = lambda;
            let (_left, right) = params.two()?;
            (
                Arc::clone(&SPARK_ARRAY_SORT_SWAPPED_UDF),
                expr::Expr::Lambda(Lambda {
                    params: vec![right],
                    body,
                }),
            )
        }
        comparator => (Arc::clone(&SPARK_ARRAY_SORT_UDF), comparator),
    };
    Ok(expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![array, comparator],
    )))
}

pub(super) fn list_built_in_lambda_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("aggregate", F::custom(aggregate)),
        ("array_sort", F::custom(array_sort)),
        ("exists", F::custom(exists)),
        ("filter", F::custom(filter)),
        ("forall", F::custom(forall)),
        ("map_filter", F::custom(map_filter)),
        ("map_zip_with", F::custom(map_zip_with)),
        ("reduce", F::custom(aggregate)),
        ("transform", F::custom(transform)),
        ("transform_keys", F::custom(transform_keys)),
        ("transform_values", F::custom(transform_values)),
        ("zip_with", F::custom(zip_with)),
    ]
}

fn zip_with(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (left, right, function) = input.arguments.three()?;
    let (left, right, function) = bind_zip_function(
        "zip_with",
        left,
        right,
        function,
        schema,
        &["__zip_left", "__zip_right"],
        untyped_null_array_type(),
    )?;
    let right = lambda_with_fresh_parameter(right, "__zip_right")?;
    let hof = expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::clone(&SPARK_ARRAY_ZIP_WITH_UDF),
        vec![left, right, function.clone()],
    ));
    Ok(preserve_hof_list_lambda_metadata(
        hof,
        &function,
        schema.as_ref(),
    ))
}

fn map_key_type(data_type: &DataType) -> Option<&DataType> {
    let DataType::Map(entries, _) = data_type else {
        return None;
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return None;
    };
    fields.first().map(|field| field.data_type())
}

fn rewrite_map_zip_with_temporal_key(
    map: expr::Expr,
    target_key_type: &DataType,
    schema: &DFSchemaRef,
    ansi_mode: bool,
    session_timezone: &Arc<str>,
) -> PlanResult<expr::Expr> {
    let map_type = map.get_type(schema.as_ref())?;
    let DataType::Map(entries, _) = &map_type else {
        return Ok(map);
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return Ok(map);
    };
    if fields.len() != 2 {
        return Ok(map);
    }
    let key_field = &fields[0];
    let source_key_type = key_field.data_type();
    if source_key_type == target_key_type {
        return Ok(map);
    }

    let key_parameter = "__map_zip_temporal_key";
    let value_parameter = "__map_zip_temporal_value";
    let key = expr::Expr::LambdaVariable(LambdaVariable::new(
        key_parameter.to_owned(),
        Some(Arc::clone(key_field)),
    ));
    let body = match (source_key_type, target_key_type) {
        (
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None),
            DataType::Timestamp(TimeUnit::Microsecond, Some(_)),
        ) => cast_timestamp_ntz_to_ltz(
            cast(key, DataType::Timestamp(TimeUnit::Microsecond, None)),
            session_timezone,
            false,
        ),
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Timestamp(TimeUnit::Microsecond, timezone),
        ) => ScalarUDF::from(Timestamp::try_new(
            timezone.as_ref().map(|_| Arc::clone(session_timezone)),
            ansi_mode,
            false,
        )?)
        .call(vec![key]),
        (
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) => ScalarUDF::from(ToUtf8::new().with_timezone(Some(Arc::clone(session_timezone))))
            .call(vec![key]),
        _ => return Ok(map),
    };
    let lambda = expr::Expr::Lambda(Lambda::new(
        vec![key_parameter.to_owned(), value_parameter.to_owned()],
        body,
    ));
    let udf = Arc::new(HigherOrderUDF::new_from_impl(
        TransformKeys::new_preserving_duplicates(),
    ));
    Ok(expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        udf,
        vec![map, lambda],
    )))
}

fn map_zip_with(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let plan_config = input.function_context.plan_config;
    let (left, right, function) = input.arguments.three()?;
    let (mut left, mut right, function) = bind_zip_function(
        "map_zip_with",
        left,
        right,
        function,
        schema,
        &[
            "__map_zip_key",
            "__map_zip_left_value",
            "__map_zip_right_value",
        ],
        map_type_from_key_value_types(&DataType::Null, &DataType::Null),
    )?;
    let left_type = left.get_type(schema.as_ref())?;
    let right_type = right.get_type(schema.as_ref())?;
    if let (Some(left_key), Some(right_key)) = (map_key_type(&left_type), map_key_type(&right_type))
        && let Some(target_key_type) = set_operation_coercion(
            left_key,
            right_key,
            plan_config.ansi_mode,
            &plan_config.session_timezone_label(),
        )
    {
        left = rewrite_map_zip_with_temporal_key(
            left,
            &target_key_type,
            schema,
            plan_config.ansi_mode,
            &plan_config.session_timezone,
        )?;
        right = rewrite_map_zip_with_temporal_key(
            right,
            &target_key_type,
            schema,
            plan_config.ansi_mode,
            &plan_config.session_timezone,
        )?;
    }
    let right = lambda_with_fresh_parameter(right, "__map_zip_right")?;
    let udf = MapZipWith::new(plan_config.ansi_mode, plan_config.session_timezone_label());
    let hof = expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(udf)),
        vec![left, right, function.clone()],
    ));
    Ok(preserve_hof_map_lambda_metadata(
        hof,
        &function,
        schema.as_ref(),
        false,
    ))
}
