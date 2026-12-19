// SPDX-License-Identifier: Apache-2.0

use datafusion_expr::{Expr, ScalarUDF, expr};
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::xml::from_xml::FromXml;
use sail_function::scalar::xml::schema_of_xml::SchemaOfXml;
use sail_function::scalar::xml::to_xml::ToXml;
use sail_function::scalar::xml::xpath::Xpath;
use sail_function::scalar::xml::xpath_typed::{XpathTyped, XpathTypedKind};

use crate::config::DefaultTimestampType;
use crate::error::PlanResult;
use crate::function::common::{ScalarFunction, ScalarFunctionInput};

fn xpath(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (xml, path) = input.arguments.two()?;
    let func = Xpath::new();
    Ok(Expr::ScalarFunction(expr::ScalarFunction {
        func: std::sync::Arc::new(ScalarUDF::from(func)),
        args: vec![xml, path],
    }))
}

fn xpath_typed(kind: XpathTypedKind) -> impl Fn(ScalarFunctionInput) -> PlanResult<Expr> {
    move |input: ScalarFunctionInput| {
        let (xml, path) = input.arguments.two()?;
        let func = XpathTyped::new(kind);
        Ok(Expr::ScalarFunction(expr::ScalarFunction {
            func: std::sync::Arc::new(ScalarUDF::from(func)),
            args: vec![xml, path],
        }))
    }
}

fn to_xml(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let tz = input.function_context.plan_config.session_timezone.clone();
    let udf = ScalarUDF::from(ToXml::new(tz));
    Ok(udf.call(input.arguments))
}

fn from_xml(
    ScalarFunctionInput {
        mut arguments,
        function_context,
    }: ScalarFunctionInput,
) -> PlanResult<Expr> {
    let tz = function_context.plan_config.session_timezone.clone();
    let timestamp_ntz = matches!(
        function_context.plan_config.default_timestamp_type,
        DefaultTimestampType::TimestampNtz
    );
    if let Some(schema_arg) = arguments.get_mut(1)
        && !matches!(schema_arg, expr::Expr::Literal(_, _))
        && let Ok(scalar) = function_context.evaluate_constant(schema_arg.clone())
    {
        let scalar = match scalar {
            datafusion_common::ScalarValue::Utf8View(v)
            | datafusion_common::ScalarValue::LargeUtf8(v) => {
                datafusion_common::ScalarValue::Utf8(v)
            }
            other => other,
        };
        *schema_arg = expr::Expr::Literal(scalar, None);
    }
    let udf = ScalarUDF::from(FromXml::new(tz).with_timestamp_ntz(timestamp_ntz));
    Ok(udf.call(arguments))
}

pub(super) fn list_built_in_xml_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("from_xml", F::custom(from_xml)),
        (
            "schema_of_xml",
            F::custom(|input| {
                let config = &input.function_context.plan_config;
                let udf = ScalarUDF::from(
                    SchemaOfXml::new(
                        config.case_sensitive,
                        matches!(
                            config.default_timestamp_type,
                            crate::config::DefaultTimestampType::TimestampNtz
                        ),
                    )
                    .with_session_timezone(std::sync::Arc::clone(&config.session_timezone)),
                );
                Ok(udf.call(input.arguments))
            }),
        ),
        ("to_xml", F::custom(to_xml)),
        ("xpath", F::custom(xpath)),
        (
            "xpath_boolean",
            F::custom(xpath_typed(XpathTypedKind::Boolean)),
        ),
        (
            "xpath_double",
            F::custom(xpath_typed(XpathTypedKind::Double)),
        ),
        ("xpath_float", F::custom(xpath_typed(XpathTypedKind::Float))),
        ("xpath_int", F::custom(xpath_typed(XpathTypedKind::Int))),
        ("xpath_long", F::custom(xpath_typed(XpathTypedKind::Long))),
        (
            "xpath_number",
            F::custom(xpath_typed(XpathTypedKind::Number)),
        ),
        ("xpath_short", F::custom(xpath_typed(XpathTypedKind::Short))),
        (
            "xpath_string",
            F::custom(xpath_typed(XpathTypedKind::String)),
        ),
    ]
}
