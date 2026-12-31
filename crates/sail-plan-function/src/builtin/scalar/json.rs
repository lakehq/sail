// SPDX-License-Identifier: Apache-2.0

use chumsky::prelude::{IterParser, Parser, Rich, choice, end, extra, just, none_of, text};
use datafusion::arrow::datatypes::DataType;
use datafusion_common::ScalarValue;
use datafusion_expr::ScalarUDF;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::array::array_from_values::ArrayFromValues;
use sail_function::scalar::explode::{Explode, ExplodeKind};
use sail_function::scalar::json::{
    FromJson, SchemaOfJson, ToJson, json_as_text_udf, json_length_udf, json_object_keys_udf,
};

use crate::builtin::common::{ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput};
use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::{BoundExpr, builtin, call_udf, cast, lit, when};

fn parse_json_path(path: &str) -> Option<Vec<BoundExpr>> {
    json_path_parser().parse(path).into_result().ok()
}

fn json_path_parser<'src>()
-> impl Parser<'src, &'src str, Vec<BoundExpr>, extra::Err<Rich<'src, char>>> {
    let dot_key = just('.')
        .ignore_then(
            none_of(['.', '['])
                .repeated()
                .at_least(1)
                .collect::<String>(),
        )
        .map(lit);

    let bracket_key = just('[')
        .ignore_then(just('\''))
        .ignore_then(none_of('\'').repeated().collect::<String>())
        .then_ignore(just('\''))
        .then_ignore(just(']'))
        .map(lit);

    let index = just('[')
        .ignore_then(text::int(10).try_map(|digits: &str, span| {
            digits
                .parse::<i64>()
                .map(lit)
                .map_err(|e| Rich::custom(span, e.to_string()))
        }))
        .then_ignore(just(']'));

    just('$')
        .ignore_then(
            choice((dot_key, bracket_key, index))
                .repeated()
                .collect::<Vec<_>>(),
        )
        .then_ignore(end())
}

fn get_json_object(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let (expr, path) = input.arguments.two()?;
    let paths: Vec<BoundExpr> = if let Some(ScalarValue::Utf8(Some(value))) = path.as_literal() {
        let Some(keys) = parse_json_path(value) else {
            return Ok(lit(ScalarValue::Utf8(None)));
        };
        keys
    } else {
        vec![
            when(path.clone().like(lit("$.%")), builtin::substr(path, lit(3)))
                .when(lit(true), lit(""))
                .end()?,
        ]
    };
    let mut args = Vec::with_capacity(1 + paths.len());
    args.push(expr);
    args.extend(paths);
    Ok(call_udf(json_as_text_udf(), args))
}

fn json_array_length(json_data: BoundExpr) -> BoundExpr {
    cast(
        call_udf(json_length_udf(), vec![json_data]),
        DataType::Int32,
    )
}

fn json_object_keys(json_data: BoundExpr) -> BoundExpr {
    call_udf(json_object_keys_udf(), vec![json_data])
}

fn to_json(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    match input.arguments.len() {
        1 | 2 => Ok(call_udf(
            ScalarUDF::from(
                ToJson::new(input.function_context.plan_config.session_timezone.clone())
                    .with_ignore_null_fields(
                        input
                            .function_context
                            .plan_config
                            .json_generator_ignore_null_fields,
                    ),
            ),
            input.arguments,
        )),
        n => Err(PlanFunctionError::invalid(format!(
            "to_json expects 1 or 2 arguments, got {n}"
        ))),
    }
}

fn from_json(
    ScalarFunctionInput {
        arguments,
        function_context,
    }: ScalarFunctionInput,
) -> PlanFunctionResult<BoundExpr> {
    let tz = function_context.plan_config.session_timezone.clone();
    Ok(call_udf(ScalarUDF::from(FromJson::new(tz)), arguments))
}

pub(crate) fn json_tuple(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput { arguments, .. } = input;

    let (_json_expr, field_names) = arguments.split_first().ok_or_else(|| {
        PlanFunctionError::invalid(
            "json_tuple requires at least 2 arguments (json string and at least one field name)",
        )
    })?;

    for expr in field_names {
        match expr.as_literal() {
            Some(ScalarValue::Utf8(Some(_))) => (),
            _ => {
                return Err(PlanFunctionError::invalid(
                    "json_tuple field names must be string literals",
                ));
            }
        }
    }

    let json_tuple_expr = builtin::spark_json_tuple(arguments);
    let array_expr = call_udf(
        ScalarUDF::from(ArrayFromValues::new()),
        vec![json_tuple_expr],
    );
    Ok(call_udf(
        ScalarUDF::from(Explode::new(ExplodeKind::Inline)),
        vec![array_expr],
    ))
}

pub(super) fn list_built_in_json_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        ("from_json", F::custom(from_json)),
        ("get_json_object", F::custom(get_json_object)),
        ("json_array_length", F::unary(json_array_length)),
        ("json_object_keys", F::unary(json_object_keys)),
        ("json_tuple", F::custom(json_tuple)),
        ("schema_of_json", F::udf(SchemaOfJson::new())),
        ("to_json", F::custom(to_json)),
    ]
}
