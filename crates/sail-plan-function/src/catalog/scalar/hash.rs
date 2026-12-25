// SPDX-License-Identifier: Apache-2.0

use datafusion_common::ScalarValue;
use datafusion_expr::ScalarUDF;
use datafusion_spark::function::hash::xxhash64::SparkXxhash64;
use datafusion_spark::function::math::hex::SparkHex;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::hash::murmur3_hash::Murmur3Hash;
use sail_function::scalar::string::lower::LowerFunc;

use crate::catalog::common::{ScalarFunction, ScalarFunctionInput};
use crate::catalog::error::{PlanError, PlanResult};
use crate::expr::{FunctionExpr, call_udf, udf_fn};

fn sha2(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let (expr, bit_length) = arguments.two()?;
    let result = match bit_length.as_literal(function_context.type_ctx) {
        Some(ScalarValue::Int32(Some(0 | 256)) | ScalarValue::Int64(Some(0 | 256))) => {
            udf_fn::sha256(expr)
        }
        Some(ScalarValue::Int32(Some(224)) | ScalarValue::Int64(Some(224))) => udf_fn::sha224(expr),
        Some(ScalarValue::Int32(Some(384)) | ScalarValue::Int64(Some(384))) => udf_fn::sha384(expr),
        Some(ScalarValue::Int32(Some(512)) | ScalarValue::Int64(Some(512))) => udf_fn::sha512(expr),
        _ => {
            return Err(PlanError::invalid(
                "The second argument of sha2 must be a literal integer.",
            ));
        }
    };
    let hex = call_udf(ScalarUDF::from(SparkHex::new()), vec![result]);
    Ok(call_udf(ScalarUDF::from(LowerFunc::new()), vec![hex]))
}

pub(super) fn list_built_in_hash_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::catalog::common::ScalarFunctionBuilder as F;

    vec![
        ("crc32", F::unary(udf_fn::spark_crc32)),
        ("hash", F::udf(Murmur3Hash::new())),
        ("md5", F::unary(udf_fn::md5)),
        ("sha", F::unary(udf_fn::spark_sha1)),
        ("sha1", F::unary(udf_fn::spark_sha1)),
        ("sha2", F::custom(sha2)),
        ("xxhash64", F::udf(SparkXxhash64::new())),
    ]
}
