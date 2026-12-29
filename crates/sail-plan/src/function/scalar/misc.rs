// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::functions::expr_fn;
use datafusion_common::ScalarValue;
use datafusion_expr::{ExprSchemable, Operator, ScalarUDF, cast, expr, lit, when};
use datafusion_spark::function::bitmap::expr_fn as bitmap_fn;
use sail_catalog::manager::CatalogManager;
use sail_catalog::utils::quote_namespace_if_needed;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::input_file::{InputFileBlockLengthFunc, InputFileBlockStartFunc};
use sail_common_datafusion::session::plan::PlanService;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_function::scalar::misc::aes::{AESDecrypt, AESEncrypt, TryAESDecrypt, TryAESEncrypt};
use sail_function::scalar::misc::hll_sketch::{HllSketchEstimate, HllUnion};
use sail_function::scalar::misc::hmac::Hmac;
use sail_function::scalar::misc::monotonically_increasing_id::MonotonicallyIncreasingId;
use sail_function::scalar::misc::partition_id::PartitionId;
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_function::scalar::misc::theta_sketch::{
    ThetaDifference, ThetaIntersection, ThetaSketchEstimate, ThetaUnion,
};
use sail_function::scalar::misc::tuple_sketch::{TupleSketchOp, TupleSketchScalar};
use sail_function::scalar::misc::uuid::Uuid;
use sail_function::scalar::misc::version::Version;
use sail_function::sketch::{DEFAULT_THETA_LG_NOM_ENTRIES, SummaryKind};

use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionInput};

fn assert_true(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput { arguments, .. } = input;
    let (err_msg, col) = if arguments.len() == 1 {
        let col = arguments.one()?;
        (
            // Need to do this order to avoid the "value used after being moved" error.
            lit(ScalarValue::Utf8(Some(format!("'{}' is not true!", col)))),
            col,
        )
    } else if arguments.len() == 2 {
        let (col, err_msg) = arguments.two()?;
        (err_msg, col)
    } else {
        return Err(PlanError::invalid(format!(
            "assert_true expects at most two arguments, got {}",
            arguments.len()
        )));
    };

    // TODO: Add PySpark tests once we have the pytest setup for the library.
    //  Ref link: https://github.com/lakehq/sail/pull/122#discussion_r1716235731
    Ok(expr::Expr::Case(expr::Case {
        expr: None,
        when_then_expr: vec![(
            Box::new(expr::Expr::Not(Box::new(col.clone()))),
            Box::new(expr::Expr::ScalarFunction(expr::ScalarFunction {
                func: Arc::new(ScalarUDF::from(RaiseError::new())),
                args: vec![err_msg],
            })),
        )],
        else_expr: Some(Box::new(lit(ScalarValue::Null))),
    }))
}

fn current_catalog(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    input.arguments.zero()?;
    let catalog_manager = input
        .function_context
        .session_context
        .extension::<CatalogManager>()?;
    Ok(lit(catalog_manager.default_catalog()?.to_string()))
}

fn current_database(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    input.arguments.zero()?;
    let catalog_manager = input
        .function_context
        .session_context
        .extension::<CatalogManager>()?;
    Ok(lit(quote_namespace_if_needed(
        &catalog_manager.default_database()?,
    )))
}

fn current_user(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    input.arguments.zero()?;
    Ok(lit(input
        .function_context
        .plan_config
        .session_user_id
        .clone()))
}

fn input_file_name() -> expr::Expr {
    // COALESCE gives the expression Spark's non-nullable string schema; it does not catch errors.
    // RewriteInputFileMetadataFallback replaces the UDF with an empty string outside file scans
    // before execution, since DataFusion's UDF cannot be evaluated directly.
    ScalarUDF::from(CoalesceFunc::new()).call(vec![expr_fn::input_file_name(), lit("")])
}

fn input_file_block_start() -> expr::Expr {
    ScalarUDF::from(InputFileBlockStartFunc::new()).call(vec![])
}

fn input_file_block_length() -> expr::Expr {
    ScalarUDF::from(InputFileBlockLengthFunc::new()).call(vec![])
}

fn type_of(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let expr = arguments.one()?;
    let data_type = expr.get_type(function_context.schema)?;
    let service = function_context
        .session_context
        .extension::<PlanService>()?;
    let type_of = service
        .plan_formatter()
        .data_type_to_simple_string(&data_type)?;
    Ok(lit(type_of))
}

fn bitmap_bit_position(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput { arguments, .. } = input;
    let value = arguments.one()?;
    let num_bits = 8 * 4 * 1024;
    Ok(when(
        value.clone().gt(lit(0)),
        (value.clone() - lit(1)) % lit(num_bits),
    )
    .when(lit(true), (-value) % lit(num_bits))
    .end()?)
}

fn bitmap_bucket_number(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput { arguments, .. } = input;
    let value = arguments.one()?;
    let num_bits = 8 * 4 * 1024;
    Ok(when(
        value.clone().gt(lit(0)),
        lit(1) + (value.clone() - lit(1)) / lit(num_bits),
    )
    .when(lit(true), value / lit(num_bits))
    .end()?)
}

fn theta_union(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput { arguments, .. } = input;
    let arguments = match arguments.len() {
        2 => {
            let (first, second) = arguments.two()?;
            vec![first, second, lit(DEFAULT_THETA_LG_NOM_ENTRIES)]
        }
        3 => {
            let (first, second, lg_nom_entries) = arguments.three()?;
            vec![first, second, cast(lg_nom_entries, DataType::Int32)]
        }
        count => {
            return Err(PlanError::invalid(format!(
                "theta_union requires 2 or 3 arguments, got {count}"
            )));
        }
    };
    Ok(ScalarUDF::from(ThetaUnion::new()).call(arguments))
}

fn hll_union(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput { arguments, .. } = input;
    let arguments = match arguments.len() {
        2 => {
            let (first, second) = arguments.two()?;
            vec![first, second, lit(false)]
        }
        3 => {
            let (first, second, allow_different_lg_config_k) = arguments.three()?;
            vec![
                first,
                second,
                cast(allow_different_lg_config_k, DataType::Boolean),
            ]
        }
        count => {
            return Err(PlanError::invalid(format!(
                "hll_union requires 2 or 3 arguments, got {count}"
            )));
        }
    };
    Ok(ScalarUDF::from(HllUnion::new()).call(arguments))
}

pub(super) fn list_built_in_misc_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("aes_decrypt", F::udf(AESDecrypt::new())),
        ("aes_encrypt", F::udf(AESEncrypt::new())),
        ("assert_true", F::custom(assert_true)),
        ("bitmap_bit_position", F::custom(bitmap_bit_position)),
        ("bitmap_bucket_number", F::custom(bitmap_bucket_number)),
        ("bitmap_count", F::unary(bitmap_fn::bitmap_count)),
        ("current_catalog", F::custom(current_catalog)),
        ("current_database", F::custom(current_database)),
        ("current_path", F::unknown("current_path")),
        ("current_schema", F::custom(current_database)),
        ("current_user", F::custom(current_user)),
        ("from_protobuf", F::unknown("from_protobuf")),
        ("equal_null", F::binary_op(Operator::IsNotDistinctFrom)),
        ("hmac", F::udf(Hmac::new())),
        ("approx_top_k_estimate", F::unknown("approx_top_k_estimate")),
        (
            "kll_sketch_get_n_bigint",
            F::unknown("kll_sketch_get_n_bigint"),
        ),
        (
            "kll_sketch_get_n_double",
            F::unknown("kll_sketch_get_n_double"),
        ),
        (
            "kll_sketch_get_n_float",
            F::unknown("kll_sketch_get_n_float"),
        ),
        (
            "kll_sketch_get_quantile_bigint",
            F::unknown("kll_sketch_get_quantile_bigint"),
        ),
        (
            "kll_sketch_get_quantile_double",
            F::unknown("kll_sketch_get_quantile_double"),
        ),
        (
            "kll_sketch_get_quantile_float",
            F::unknown("kll_sketch_get_quantile_float"),
        ),
        (
            "kll_sketch_get_rank_bigint",
            F::unknown("kll_sketch_get_rank_bigint"),
        ),
        (
            "kll_sketch_get_rank_double",
            F::unknown("kll_sketch_get_rank_double"),
        ),
        (
            "kll_sketch_get_rank_float",
            F::unknown("kll_sketch_get_rank_float"),
        ),
        (
            "kll_sketch_merge_bigint",
            F::unknown("kll_sketch_merge_bigint"),
        ),
        (
            "kll_sketch_merge_double",
            F::unknown("kll_sketch_merge_double"),
        ),
        (
            "kll_sketch_merge_float",
            F::unknown("kll_sketch_merge_float"),
        ),
        (
            "kll_sketch_to_string_bigint",
            F::unknown("kll_sketch_to_string_bigint"),
        ),
        (
            "kll_sketch_to_string_double",
            F::unknown("kll_sketch_to_string_double"),
        ),
        (
            "kll_sketch_to_string_float",
            F::unknown("kll_sketch_to_string_float"),
        ),
        ("hll_sketch_estimate", F::udf(HllSketchEstimate::new())),
        ("hll_union", F::custom(hll_union)),
        ("theta_difference", F::udf(ThetaDifference::new())),
        ("theta_intersection", F::udf(ThetaIntersection::new())),
        ("theta_sketch_estimate", F::udf(ThetaSketchEstimate::new())),
        ("theta_union", F::custom(theta_union)),
        (
            "tuple_difference_double",
            F::udf(TupleSketchScalar::new(
                TupleSketchOp::Difference,
                SummaryKind::Double,
            )),
        ),
        (
            "tuple_difference_integer",
            F::udf(TupleSketchScalar::new(
                TupleSketchOp::Difference,
                SummaryKind::Integer,
            )),
        ),
        (
            "tuple_difference_theta_double",
            F::udf(TupleSketchScalar::new(
                TupleSketchOp::DifferenceTheta,
                SummaryKind::Double,
            )),
        ),
        (
            "tuple_difference_theta_integer",
            F::udf(TupleSketchScalar::new(
                TupleSketchOp::DifferenceTheta,
                SummaryKind::Integer,
            )),
        ),
        (
            "tuple_intersection_double",
            F::udf(TupleSketchScalar::new(
                TupleSketchOp::Intersection,
                SummaryKind::Double,
            )),
        ),
        (
            "tuple_intersection_integer",
            F::udf(TupleSketchScalar::new(
                TupleSketchOp::Intersection,
                SummaryKind::Integer,
            )),
        ),
        (
            "tuple_intersection_theta_double",
            F::udf(TupleSketchScalar::new(
                TupleSketchOp::IntersectionTheta,
                SummaryKind::Double,
            )),
        ),
        (
            "tuple_intersection_theta_integer",
            F::udf(TupleSketchScalar::new(
                TupleSketchOp::IntersectionTheta,
                SummaryKind::Integer,
            )),
        ),
        (
            "tuple_sketch_estimate_double",
            F::udf(TupleSketchScalar::new(
                TupleSketchOp::Estimate,
                SummaryKind::Double,
            )),
        ),
        (
            "tuple_sketch_estimate_integer",
            F::udf(TupleSketchScalar::new(
                TupleSketchOp::Estimate,
                SummaryKind::Integer,
            )),
        ),
        (
            "tuple_sketch_summary_double",
            F::udf(TupleSketchScalar::new(
                TupleSketchOp::Summary,
                SummaryKind::Double,
            )),
        ),
        (
            "tuple_sketch_summary_integer",
            F::udf(TupleSketchScalar::new(
                TupleSketchOp::Summary,
                SummaryKind::Integer,
            )),
        ),
        (
            "tuple_sketch_theta_double",
            F::udf(TupleSketchScalar::new(
                TupleSketchOp::Theta,
                SummaryKind::Double,
            )),
        ),
        (
            "tuple_sketch_theta_integer",
            F::udf(TupleSketchScalar::new(
                TupleSketchOp::Theta,
                SummaryKind::Integer,
            )),
        ),
        (
            "tuple_union_double",
            F::udf(TupleSketchScalar::new(
                TupleSketchOp::Union,
                SummaryKind::Double,
            )),
        ),
        (
            "tuple_union_integer",
            F::udf(TupleSketchScalar::new(
                TupleSketchOp::Union,
                SummaryKind::Integer,
            )),
        ),
        (
            "tuple_union_theta_double",
            F::udf(TupleSketchScalar::new(
                TupleSketchOp::UnionTheta,
                SummaryKind::Double,
            )),
        ),
        (
            "tuple_union_theta_integer",
            F::udf(TupleSketchScalar::new(
                TupleSketchOp::UnionTheta,
                SummaryKind::Integer,
            )),
        ),
        (
            "input_file_block_length",
            F::nullary(input_file_block_length),
        ),
        ("input_file_block_start", F::nullary(input_file_block_start)),
        ("input_file_name", F::nullary(input_file_name)),
        ("java_method", F::unknown("java_method")),
        (
            "monotonically_increasing_id",
            F::udf(MonotonicallyIncreasingId::new()),
        ),
        ("raise_error", F::udf(RaiseError::new())),
        ("reflect", F::unknown("reflect")),
        ("session_user", F::custom(current_user)),
        ("spark_partition_id", F::udf(PartitionId::new())),
        ("to_protobuf", F::unknown("to_protobuf")),
        ("try_aes_encrypt", F::udf(TryAESEncrypt::new())),
        ("try_aes_decrypt", F::udf(TryAESDecrypt::new())),
        ("try_reflect", F::unknown("try_reflect")),
        ("typeof", F::custom(type_of)),
        ("user", F::custom(current_user)),
        ("uuid", F::udf(Uuid::new())),
        ("version", F::udf(Version::new())),
    ]
}
