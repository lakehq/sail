// SPDX-License-Identifier: Apache-2.0

use datafusion_expr::ScalarUDF;
use sail_function::scalar::variant::is_variant_null::IsVariantNullUdf;
use sail_function::scalar::variant::parse_json::ParseJson;
use sail_function::scalar::variant::schema_of_variant::SchemaOfVariantUdf;
use sail_function::scalar::variant::to_variant_object::ToVariantObjectUdf;
use sail_function::scalar::variant::variant_get::VariantGet;
use sail_function::scalar::variant::variant_to_json::VariantToJsonUdf;

use crate::config::DefaultTimestampType;
use crate::function::common::ScalarFunction;

fn variant_get(safe: bool) -> ScalarFunction {
    crate::function::common::ScalarFunctionBuilder::custom(move |input| {
        let config = &input.function_context.plan_config;
        let timezone = config.session_timezone.clone();
        let timestamp_ntz = matches!(
            config.default_timestamp_type,
            DefaultTimestampType::TimestampNtz
        );
        Ok(
            ScalarUDF::from(VariantGet::new(safe, timezone).with_timestamp_ntz(timestamp_ntz))
                .call(input.arguments),
        )
    })
}

pub(super) fn list_built_in_variant_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("is_valid_variant", F::unknown("is_valid_variant")),
        ("is_variant_null", F::udf(IsVariantNullUdf::new())),
        ("parse_json", F::udf(ParseJson::new(false))),
        ("schema_of_variant", F::udf(SchemaOfVariantUdf::new())),
        // schema_of_variant_agg is registered as an aggregate function
        ("to_variant_object", F::udf(ToVariantObjectUdf::new())),
        ("try_parse_json", F::udf(ParseJson::new(true))),
        (
            "try_variant_array_append",
            F::unknown("try_variant_array_append"),
        ),
        ("try_variant_get", variant_get(true)),
        ("variant_array_append", F::unknown("variant_array_append")),
        ("variant_delete", F::unknown("variant_delete")),
        ("try_variant_insert", F::unknown("try_variant_insert")),
        ("try_variant_set", F::unknown("try_variant_set")),
        ("variant_get", variant_get(false)),
        ("variant_insert", F::unknown("variant_insert")),
        ("variant_set", F::unknown("variant_set")),
        ("variant_strip_nulls", F::unknown("variant_strip_nulls")),
        (
            "variant_to_json",
            F::custom(|input| {
                Ok(ScalarUDF::from(VariantToJsonUdf::new(
                    input.function_context.plan_config.session_timezone.clone(),
                ))
                .call(input.arguments))
            }),
        ),
    ]
}
