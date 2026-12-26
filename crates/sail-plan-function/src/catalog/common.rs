// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{ListArray, new_empty_array};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::prelude::SessionContext;
use datafusion_common::ScalarValue;
use datafusion_expr::{
    AggregateUDF, Operator, ScalarUDF, ScalarUDFImpl, WindowFunctionDefinition, WindowUDF,
};
use sail_common_datafusion::metadata::field_with_type_metadata;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_function::scalar::normalize_float_keys::NormalizeFloatKeys;
use sail_function::sketch::{DEFAULT_HLL_LG_CONFIG_K, DEFAULT_THETA_LG_NOM_ENTRIES};

use crate::catalog::config::PlanConfig;
use crate::catalog::error::{IntoPlanResult, PlanError, PlanResult};
use crate::expr::{FunctionExpr, TypeEvalContext, call_udf, cast, lit};

pub struct FunctionContextInput<'a> {
    pub argument_display_names: &'a [String],
    pub plan_config: &'a Arc<PlanConfig>,
    pub type_ctx: &'a TypeEvalContext<'a>,
    pub session_context: Option<&'a SessionContext>,
    pub default_catalog: Option<&'a str>,
    pub default_database: Option<&'a [String]>,
}

pub struct ScalarFunctionInput<'a> {
    pub arguments: Vec<FunctionExpr>,
    pub function_context: FunctionContextInput<'a>,
}

pub(crate) type ScalarFunction =
    Arc<dyn Fn(ScalarFunctionInput) -> PlanResult<FunctionExpr> + Send + Sync>;

pub(crate) struct ScalarFunctionBuilder;

impl ScalarFunctionBuilder {
    pub fn nullary<F, R>(f: F) -> ScalarFunction
    where
        F: Fn() -> R + Send + Sync + 'static,
        R: IntoPlanResult<FunctionExpr>,
    {
        Arc::new(
            move |ScalarFunctionInput {
                      arguments,
                      function_context: _,
                  }| {
                arguments.zero()?;
                f().into_plan_result()
            },
        )
    }

    pub fn unary<F, R>(f: F) -> ScalarFunction
    where
        F: Fn(FunctionExpr) -> R + Send + Sync + 'static,
        R: IntoPlanResult<FunctionExpr>,
    {
        Arc::new(
            move |ScalarFunctionInput {
                      arguments,
                      function_context: _,
                  }| f(arguments.one()?).into_plan_result(),
        )
    }

    pub fn binary<F, R>(f: F) -> ScalarFunction
    where
        F: Fn(FunctionExpr, FunctionExpr) -> R + Send + Sync + 'static,
        R: IntoPlanResult<FunctionExpr>,
    {
        Arc::new(
            move |ScalarFunctionInput {
                      arguments,
                      function_context: _,
                  }| {
                let (left, right) = arguments.two()?;
                f(left, right).into_plan_result()
            },
        )
    }

    pub fn ternary<F, R>(f: F) -> ScalarFunction
    where
        F: Fn(FunctionExpr, FunctionExpr, FunctionExpr) -> R + Send + Sync + 'static,
        R: IntoPlanResult<FunctionExpr>,
    {
        Arc::new(
            move |ScalarFunctionInput {
                      arguments,
                      function_context: _,
                  }| {
                let (first, second, third) = arguments.three()?;
                f(first, second, third).into_plan_result()
            },
        )
    }

    pub fn quaternary<F, R>(f: F) -> ScalarFunction
    where
        F: Fn(FunctionExpr, FunctionExpr, FunctionExpr, FunctionExpr) -> R + Send + Sync + 'static,
        R: IntoPlanResult<FunctionExpr>,
    {
        Arc::new(
            move |ScalarFunctionInput {
                      arguments,
                      function_context: _,
                  }| {
                let (first, second, third, fourth) = arguments.four()?;
                f(first, second, third, fourth).into_plan_result()
            },
        )
    }

    pub fn var_arg<F, R>(f: F) -> ScalarFunction
    where
        F: Fn(Vec<FunctionExpr>) -> R + Send + Sync + 'static,
        R: IntoPlanResult<FunctionExpr>,
    {
        Arc::new(
            move |ScalarFunctionInput {
                      arguments,
                      function_context: _,
                  }| f(arguments).into_plan_result(),
        )
    }

    pub fn binary_op(op: Operator) -> ScalarFunction {
        Arc::new(
            move |ScalarFunctionInput {
                      arguments,
                      function_context: _,
                  }| {
                let (left, right) = arguments.two()?;
                Ok(FunctionExpr::Binary {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                })
            },
        )
    }

    pub fn cast(data_type: DataType) -> ScalarFunction {
        Arc::new(
            move |ScalarFunctionInput {
                      arguments,
                      function_context: _,
                  }| { Ok(cast(arguments.one()?, data_type.clone())) },
        )
    }

    pub fn udf<F>(f: F) -> ScalarFunction
    where
        F: ScalarUDFImpl + Send + Sync + 'static,
    {
        let func = Arc::new(ScalarUDF::from(f));
        Arc::new(
            move |ScalarFunctionInput {
                      arguments,
                      function_context: _,
                  }| { Ok(call_udf(Arc::clone(&func), arguments)) },
        )
    }

    #[expect(dead_code)]
    pub fn scalar_udf<F>(f: F) -> ScalarFunction
    where
        F: Fn() -> Arc<ScalarUDF> + Send + Sync + 'static,
    {
        Arc::new(
            move |ScalarFunctionInput {
                      arguments,
                      function_context: _,
                  }| { Ok(call_udf(f(), arguments)) },
        )
    }

    pub fn custom<F>(f: F) -> ScalarFunction
    where
        F: Fn(ScalarFunctionInput) -> PlanResult<FunctionExpr> + Send + Sync + 'static,
    {
        Arc::new(f)
    }

    pub fn unknown(name: &str) -> ScalarFunction {
        let name = name.to_string();
        Arc::new(move |_| Err(PlanError::todo(format!("function: {name}"))))
    }
}

pub struct AggFunctionInput<'a> {
    pub arguments: Vec<FunctionExpr>,
    pub distinct: bool,
    pub ignore_nulls: Option<bool>,
    pub has_filter: bool,
    pub order_by_args: Vec<FunctionExpr>,
    pub function_context: FunctionContextInput<'a>,
}

pub(crate) type AggFunction =
    Arc<dyn Fn(AggFunctionInput) -> PlanResult<FunctionExpr> + Send + Sync>;

pub(crate) struct AggFunctionBuilder;

impl AggFunctionBuilder {
    pub fn default<F>(f: F) -> AggFunction
    where
        F: Fn() -> Arc<AggregateUDF> + Send + Sync + 'static,
    {
        Arc::new(move |input| {
            let AggFunctionInput {
                arguments,
                distinct,
                ignore_nulls,
                has_filter: _,
                order_by_args: _,
                function_context: _,
            } = input;
            Ok(FunctionExpr::aggregate_udf(
                f(),
                arguments,
                distinct,
                ignore_nulls.unwrap_or(false),
            ))
        })
    }

    pub fn custom<F>(f: F) -> AggFunction
    where
        F: Fn(AggFunctionInput) -> PlanResult<FunctionExpr> + Send + Sync + 'static,
    {
        Arc::new(f)
    }

    pub fn unknown(name: &str) -> AggFunction {
        let name = name.to_string();
        Arc::new(move |_| Err(PlanError::todo(format!("function: {name}"))))
    }
}

pub struct WinFunctionInput<'a> {
    pub arguments: Vec<FunctionExpr>,
    pub ignore_nulls: Option<bool>,
    pub distinct: bool,
    pub function_context: FunctionContextInput<'a>,
}

pub(crate) type WinFunction =
    Arc<dyn Fn(WinFunctionInput) -> PlanResult<FunctionExpr> + Send + Sync>;

pub(crate) struct WinFunctionBuilder;

impl WinFunctionBuilder {
    pub fn aggregate<F>(f: F) -> WinFunction
    where
        F: Fn() -> Arc<AggregateUDF> + Send + Sync + 'static,
    {
        Arc::new(move |input| {
            let WinFunctionInput {
                arguments,
                ignore_nulls,
                distinct,
                function_context: _,
            } = input;
            Ok(FunctionExpr::window_udf(
                WindowFunctionDefinition::AggregateUDF(f()),
                arguments,
                distinct,
                ignore_nulls.unwrap_or(false),
            ))
        })
    }

    pub fn window<F>(f: F) -> WinFunction
    where
        F: Fn() -> Arc<WindowUDF> + Send + Sync + 'static,
    {
        Arc::new(move |input| {
            let WinFunctionInput {
                arguments,
                ignore_nulls,
                distinct,
                function_context,
            } = input;
            let win_expr = FunctionExpr::window_udf(
                WindowFunctionDefinition::WindowUDF(f()),
                arguments,
                distinct,
                ignore_nulls.unwrap_or(false),
            );
            Ok(match win_expr.data_type(function_context.type_ctx)? {
                DataType::UInt64 => cast(win_expr, DataType::Int32),
                _ => win_expr,
            })
        })
    }

    pub fn custom<F>(f: F) -> WinFunction
    where
        F: Fn(WinFunctionInput) -> PlanResult<FunctionExpr> + Send + Sync + 'static,
    {
        Arc::new(f)
    }

    pub fn unknown(name: &str) -> WinFunction {
        let name = name.to_string();
        Arc::new(move |_| Err(PlanError::todo(format!("window function: {name}"))))
    }
}

pub(crate) fn coalesce_to_empty_array(
    agg: FunctionExpr,
    element_field: &Field,
) -> PlanResult<FunctionExpr> {
    let item_field = Arc::new(field_with_type_metadata(
        Field::LIST_FIELD_DEFAULT_NAME,
        element_field,
        true,
    ));
    let empty = ScalarValue::List(Arc::new(ListArray::try_new(
        item_field,
        OffsetBuffer::from_lengths([0]),
        new_empty_array(element_field.data_type()),
        None,
    )?));
    Ok(call_udf(
        ScalarUDF::from(CoalesceFunc::new()),
        vec![agg, lit(empty)],
    ))
}

pub(crate) fn normalize_distinct_floats(
    argument: FunctionExpr,
    data_type: &DataType,
) -> FunctionExpr {
    if NormalizeFloatKeys::has_float(data_type) {
        call_udf(ScalarUDF::from(NormalizeFloatKeys::new()), vec![argument])
    } else {
        argument
    }
}

pub(crate) fn coerce_ansi_integral_float_values(
    values: Vec<FunctionExpr>,
    function_context: &FunctionContextInput<'_>,
) -> PlanResult<Vec<FunctionExpr>> {
    if !function_context.plan_config.ansi_mode {
        return Ok(values);
    }
    let data_types = values
        .iter()
        .map(|value| value.data_type(function_context.type_ctx))
        .collect::<PlanResult<Vec<_>>>()?;
    let is_integral = |dt: &DataType| {
        matches!(
            dt,
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
        )
    };
    let should_widen = data_types.iter().any(|dt| matches!(dt, DataType::Float32))
        && data_types.iter().any(is_integral)
        && data_types.iter().all(|dt| {
            matches!(dt, DataType::Null | DataType::Float32 | DataType::Float64) || is_integral(dt)
        });
    if !should_widen {
        return Ok(values);
    }
    Ok(values
        .into_iter()
        .zip(data_types)
        .map(|(value, dt)| {
            if matches!(dt, DataType::Null | DataType::Float64) {
                value
            } else {
                cast(value, DataType::Float64)
            }
        })
        .collect())
}

pub(crate) fn get_arguments_and_ignore_nulls(
    args: Vec<FunctionExpr>,
    ignore_nulls: Option<bool>,
    ctx: &crate::expr::TypeEvalContext<'_>,
) -> PlanResult<(Vec<FunctionExpr>, bool)> {
    if args.len() == 1 {
        let expr = args.one()?;
        Ok((vec![expr], ignore_nulls.unwrap_or(false)))
    } else if args.len() == 2 {
        if ignore_nulls.is_some() {
            return Err(PlanError::invalid(
                "arguments conflict with IGNORE NULLS clause",
            ));
        }
        let (expr, ignore_arg) = args.two()?;
        match ignore_arg.as_literal(ctx) {
            Some(ScalarValue::Boolean(Some(flag))) => Ok((vec![expr], *flag)),
            _ => Err(PlanError::invalid(
                "requires a boolean literal as the second argument",
            )),
        }
    } else {
        Err(PlanError::invalid("requires 1 or 2 arguments"))
    }
}

pub(crate) fn hll_args_with_default_lg(
    arguments: Vec<FunctionExpr>,
    function_name: &str,
) -> PlanResult<Vec<FunctionExpr>> {
    match arguments.len() {
        1 => {
            let value = arguments.one()?;
            Ok(vec![value, lit(DEFAULT_HLL_LG_CONFIG_K)])
        }
        2 => {
            let (value, lg_config_k) = arguments.two()?;
            Ok(vec![value, cast(lg_config_k, DataType::Int32)])
        }
        count => Err(PlanError::invalid(format!(
            "{function_name} requires 1 or 2 arguments, got {count}"
        ))),
    }
}

pub(crate) fn hll_union_args_with_default_allow_different_lg(
    arguments: Vec<FunctionExpr>,
) -> PlanResult<Vec<FunctionExpr>> {
    match arguments.len() {
        1 => {
            let value = arguments.one()?;
            Ok(vec![value, lit(false)])
        }
        2 => {
            let (value, allow_different_lg_config_k) = arguments.two()?;
            Ok(vec![
                value,
                cast(allow_different_lg_config_k, DataType::Boolean),
            ])
        }
        count => Err(PlanError::invalid(format!(
            "hll_union_agg requires 1 or 2 arguments, got {count}"
        ))),
    }
}

pub(crate) fn count_min_sketch_args(arguments: Vec<FunctionExpr>) -> PlanResult<Vec<FunctionExpr>> {
    match arguments.len() {
        4 => {
            let (value, eps, confidence, seed) = arguments.four()?;
            Ok(vec![value, eps, confidence, seed])
        }
        count => Err(PlanError::invalid(format!(
            "count_min_sketch requires 4 arguments, got {count}"
        ))),
    }
}

pub(crate) fn theta_args_with_default_lg(
    arguments: Vec<FunctionExpr>,
    function_name: &str,
) -> PlanResult<Vec<FunctionExpr>> {
    match arguments.len() {
        1 => {
            let value = arguments.one()?;
            Ok(vec![value, lit(DEFAULT_THETA_LG_NOM_ENTRIES)])
        }
        2 => {
            let (value, lg_nom_entries) = arguments.two()?;
            Ok(vec![value, cast(lg_nom_entries, DataType::Int32)])
        }
        count => Err(PlanError::invalid(format!(
            "{function_name} requires 1 or 2 arguments, got {count}"
        ))),
    }
}
