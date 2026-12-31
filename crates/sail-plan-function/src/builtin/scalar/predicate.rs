// SPDX-License-Identifier: Apache-2.0

use datafusion_common::ScalarValue;
use datafusion_expr::{Operator, ScalarUDF};
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::predicate::rewrite_like_pattern::RewriteLikePatternFunc;
use sail_function::scalar::predicate::rlike::RLike;

use crate::builtin::common::{ScalarFunction, ScalarFunctionInput};
use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::{BoundExpr, builtin, call_udf, in_list, like, lit, not};

fn extract_escape_char(escape_expr: &BoundExpr) -> PlanFunctionResult<Option<char>> {
    match escape_expr.as_literal() {
        Some(
            ScalarValue::Utf8(Some(s))
            | ScalarValue::Utf8View(Some(s))
            | ScalarValue::LargeUtf8(Some(s)),
        ) => {
            let mut chars = s.chars();
            match (chars.next(), chars.next()) {
                (Some(c), None) => Ok(Some(c)),
                _ => Err(PlanFunctionError::invalid(
                    "escape character must be a single character",
                )),
            }
        }
        _ => Err(PlanFunctionError::invalid(
            "escape character must be a string literal",
        )),
    }
}

fn build_like_expr(
    input: ScalarFunctionInput,
    case_insensitive: bool,
) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput { arguments, .. } = input;
    let n = arguments.len();
    match n {
        2 => {
            let (value, pattern) = arguments.two()?;
            Ok(like(false, value, pattern, None, case_insensitive))
        }
        3 => {
            let (value, pattern, escape) = arguments.three()?;
            let escape_char = extract_escape_char(&escape)?;
            let (pattern, escape_char) = match escape_char {
                Some(c) if c != '\\' => {
                    let rewritten = call_udf(
                        ScalarUDF::from(RewriteLikePatternFunc::new()),
                        vec![pattern, lit(c.to_string())],
                    );
                    (rewritten, Some('\\'))
                }
                _ => (pattern, escape_char),
            };
            Ok(like(false, value, pattern, escape_char, case_insensitive))
        }
        _ => Err(PlanFunctionError::invalid(format!(
            "like/ilike expects 2 or 3 arguments, got {n}"
        ))),
    }
}

fn is_in_list(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput { arguments, .. } = input;
    let (value, list) = arguments.at_least_one()?;
    Ok(in_list(value, list, false))
}

pub(super) fn list_built_in_predicate_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::builtin::common::ScalarFunctionBuilder as F;

    vec![
        ("!", F::unary(not)),
        ("!=", F::binary_op(Operator::NotEq)),
        ("<", F::binary_op(Operator::Lt)),
        ("<=", F::binary_op(Operator::LtEq)),
        ("<=>", F::binary_op(Operator::IsNotDistinctFrom)),
        ("=", F::binary_op(Operator::Eq)),
        ("==", F::binary_op(Operator::Eq)),
        (">", F::binary_op(Operator::Gt)),
        (">=", F::binary_op(Operator::GtEq)),
        ("and", F::binary_op(Operator::And)),
        ("ilike", F::custom(|input| build_like_expr(input, true))),
        ("in", F::custom(is_in_list)),
        ("isnan", F::unary(builtin::isnan)),
        ("isnotnull", F::unary(|x| x.is_not_null())),
        ("isnull", F::unary(|x| x.is_null())),
        ("like", F::custom(|input| build_like_expr(input, false))),
        ("not", F::unary(not)),
        ("or", F::binary_op(Operator::Or)),
        ("regexp", F::udf(RLike::default())),
        ("regexp_like", F::udf(RLike::default())),
        ("rlike", F::udf(RLike::default())),
    ]
}
