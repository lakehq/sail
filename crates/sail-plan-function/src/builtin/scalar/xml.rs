// SPDX-License-Identifier: Apache-2.0

use datafusion_expr::ScalarUDF;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::xml::from_xml::FromXml;
use sail_function::scalar::xml::schema_of_xml::SchemaOfXml;
use sail_function::scalar::xml::to_xml::ToXml;
use sail_function::scalar::xml::xpath::Xpath;
use sail_function::scalar::xml::xpath_typed::{XpathTyped, XpathTypedKind};

use crate::builtin::common::{ScalarFunction, ScalarFunctionInput};
use crate::error::PlanFunctionResult;
use crate::kernel::{BoundExpr, call_udf};

fn xpath(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let (xml, path) = input.arguments.two()?;
    Ok(call_udf(ScalarUDF::from(Xpath::new()), vec![xml, path]))
}

fn xpath_typed(
    kind: XpathTypedKind,
) -> impl Fn(ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    move |input: ScalarFunctionInput| {
        let (xml, path) = input.arguments.two()?;
        Ok(call_udf(
            ScalarUDF::from(XpathTyped::new(kind)),
            vec![xml, path],
        ))
    }
}

fn to_xml(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let tz = input.function_context.plan_config.session_timezone.clone();
    Ok(call_udf(ScalarUDF::from(ToXml::new(tz)), input.arguments))
}

fn from_xml(
    ScalarFunctionInput {
        arguments,
        function_context,
    }: ScalarFunctionInput,
) -> PlanFunctionResult<BoundExpr> {
    let tz = function_context.plan_config.session_timezone.clone();
    Ok(call_udf(ScalarUDF::from(FromXml::new(tz)), arguments))
}

pub(super) fn list_built_in_xml_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::builtin::common::ScalarFunctionBuilder as F;

    vec![
        ("from_xml", F::custom(from_xml)),
        (
            "schema_of_xml",
            F::custom(|input| {
                let config = &input.function_context.plan_config;
                let udf = ScalarUDF::from(SchemaOfXml::new(
                    config.case_sensitive,
                    matches!(
                        config.default_timestamp_type,
                        crate::context::DefaultTimestampType::TimestampNtz
                    ),
                ));
                Ok(call_udf(udf, input.arguments))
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
