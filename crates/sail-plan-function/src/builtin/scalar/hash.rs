// SPDX-License-Identifier: Apache-2.0

use datafusion_common::ScalarValue;
use datafusion_expr::ScalarUDF;
use datafusion_spark::function::hash::xxhash64::SparkXxhash64;
use datafusion_spark::function::math::hex::SparkHex;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::hash::murmur3_hash::Murmur3Hash;
use sail_function::scalar::string::lower::LowerFunc;

use crate::builtin::common::{ScalarFunction, ScalarFunctionInput};
use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::{BoundExpr, builtin, call_udf};

fn sha2(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput { arguments, .. } = input;
    let (expr, bit_length) = arguments.two()?;
    let result = match bit_length.as_literal() {
        Some(ScalarValue::Int32(Some(0 | 256)) | ScalarValue::Int64(Some(0 | 256))) => {
            builtin::sha256(expr)
        }
        Some(ScalarValue::Int32(Some(224)) | ScalarValue::Int64(Some(224))) => {
            builtin::sha224(expr)
        }
        Some(ScalarValue::Int32(Some(384)) | ScalarValue::Int64(Some(384))) => {
            builtin::sha384(expr)
        }
        Some(ScalarValue::Int32(Some(512)) | ScalarValue::Int64(Some(512))) => {
            builtin::sha512(expr)
        }
        _ => {
            return Err(PlanFunctionError::invalid(
                "The second argument of sha2 must be a literal integer.",
            ));
        }
    };
    let hex = call_udf(ScalarUDF::from(SparkHex::new()), vec![result]);
    Ok(call_udf(ScalarUDF::from(LowerFunc::new()), vec![hex]))
}

pub(super) fn list_built_in_hash_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::builtin::common::ScalarFunctionBuilder as F;

    vec![
        ("crc32", F::unary(builtin::spark_crc32)),
        ("hash", F::udf(Murmur3Hash::new())),
        ("md5", F::unary(builtin::md5)),
        ("sha", F::unary(builtin::spark_sha1)),
        ("sha1", F::unary(builtin::spark_sha1)),
        ("sha2", F::custom(sha2)),
        ("xxhash64", F::udf(SparkXxhash64::new())),
    ]
}
