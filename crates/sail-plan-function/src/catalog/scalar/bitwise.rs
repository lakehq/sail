// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::DataType;
use datafusion_expr::Operator;
use sail_common_datafusion::utils::items::ItemTaker;

use crate::catalog::common::{ScalarFunction, ScalarFunctionInput};
use crate::catalog::error::{PlanError, PlanResult};
use crate::expr::{FunctionExpr, cast, lit, udf_fn, when};

fn shiftrightunsigned(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (value, shift) = arguments.two()?;
    let input_type = value.data_type(function_context.type_ctx)?;

    let (unsigned_type, max_const) = match input_type.clone() {
        DataType::Int32 => Ok((DataType::UInt32, u32::MAX as u64)),
        DataType::Int64 => Ok((DataType::UInt64, u64::MAX)),
        wrong_type => Err(PlanError::InvalidArgument(format!(
            "`shiftrightunsigned`: unsupported input type {wrong_type:?}"
        ))),
    }?;

    let unsigned = when(
        value.clone().lt(lit(0)),
        lit(max_const) - (udf_fn::abs(value.clone()) - lit(1)),
    )
    .otherwise(value)?;

    Ok(cast(cast(unsigned, unsigned_type) >> shift, input_type))
}

pub(super) fn list_built_in_bitwise_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::catalog::common::ScalarFunctionBuilder as F;

    vec![
        ("&", F::binary_op(Operator::BitwiseAnd)),
        ("^", F::binary_op(Operator::BitwiseXor)),
        ("bit_count", F::unary(udf_fn::spark_bit_count)),
        ("bitwise_not", F::unary(udf_fn::spark_bitwise_not)),
        ("bit_get", F::binary(udf_fn::spark_bit_get)),
        ("getbit", F::binary(udf_fn::spark_bit_get)),
        ("shiftleft", F::binary_op(Operator::BitwiseShiftLeft)),
        ("<<", F::binary_op(Operator::BitwiseShiftLeft)),
        ("shiftright", F::binary_op(Operator::BitwiseShiftRight)),
        (">>", F::binary_op(Operator::BitwiseShiftRight)),
        ("shiftrightunsigned", F::custom(shiftrightunsigned)),
        (">>>", F::custom(shiftrightunsigned)),
        ("|", F::binary_op(Operator::BitwiseOr)),
        ("~", F::unary(|arg| (-arg) - lit(1))),
    ]
}
