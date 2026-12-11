// SPDX-License-Identifier: Apache-2.0

use hmac::{Hmac, KeyInit, Mac};
use md5::Md5;
use sha1::Sha1;
use sha2::{Sha224, Sha256, Sha384, Sha512};

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::arrow::array::{
    ArrayRef, BinaryArray, BinaryBuilder, LargeBinaryArray, LargeStringArray, StringArray,
};
use datafusion::functions::expr_fn;
use datafusion_common::ScalarValue;
use datafusion_common::cast::{
    as_binary_array, as_large_binary_array, as_large_string_array, as_null_array, as_string_array,
};
use datafusion_expr::{
    ExprSchemable, Operator, ScalarFunctionArgs, ScalarUDF, cast, expr, lit, when,
};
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
use sail_function::scalar::misc::monotonically_increasing_id::MonotonicallyIncreasingId;
use sail_function::scalar::misc::partition_id::PartitionId;
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_function::scalar::misc::theta_sketch::{
    ThetaDifference, ThetaIntersection, ThetaSketchEstimate, ThetaUnion,
};
use sail_function::scalar::misc::uuid::Uuid;
use sail_function::scalar::misc::version::Version;
use sail_function::sketch::DEFAULT_THETA_LG_NOM_ENTRIES;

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

/// Planning-time wrapper for the hmac function.
///
/// Accepts exactly 2 or 3 SQL arguments.
/// For 2 arguments, appends the literal "SHA-256" as the algorithm.
/// For 3 arguments, preserves the third argument expression unchanged.
/// Constructs a call to the three-argument HmacUdf.
fn hmac_function(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput { arguments, .. } = input;

    // Validate argument count: must be 2 or 3
    if arguments.len() < 2 || arguments.len() > 3 {
        return Err(PlanError::invalid(format!(
            "hmac: expected 2 or 3 arguments, got {}",
            arguments.len()
        )));
    }

    // Extract key and message expressions.
    // For 2 args: arguments.two() returns (key, message).
    // For 3 args: arguments.three() returns (key, message, algorithm).
    let (key_expr, message_expr) = if arguments.len() == 2 {
        let (key, message) = arguments.two()?;
        (key, message)
    } else {
        // arguments.len() == 3
        let (key, message, _) = arguments.three()?;
        (key, message)
    };

    // Algorithm expression:
    // - for 2 args: literal "SHA-256"
    // - for 3 args: the third argument expression preserved as-is
    //   (do not extract into a Rust string during planning; it could be a column).
    let algorithm_expr = if arguments.len() == 2 {
        lit(ScalarValue::Utf8(Some("SHA-256".to_string())))
    } else {
        // Three-argument form: preserve the third argument expression unchanged.
        let (_, _, alg_expr) = arguments.three()?;
        alg_expr
    };

    Ok(expr::Expr::ScalarFunction(expr::ScalarFunction {
        func: Arc::new(HmacUdf::new()),
        args: vec![key_expr, message_expr, algorithm_expr.into()],
    }))
}

/// Struct implementing `ScalarUDFImpl` for the HMAC function.
///
/// Computes keyed-hash message authentication code using the `hmac` crate
/// together with the `sha2`, `sha1` and `md-5` crates.
/// Supports 6 algorithms: SHA-224, SHA-256, SHA-384, SHA-512, SHA-1, MD5.
/// The HMAC result is raw binary MAC bytes (DataType::Binary), matching Spark's Hmac expression.
#[derive(Debug)]
pub struct HmacUdf {
    signature: datafusion_expr::Signature,
}

impl Default for HmacUdf {
    fn default() -> Self {
        Self::new()
    }
}

impl HmacUdf {
    pub fn new() -> Self {
        let sig = datafusion_expr::Signature::three_any(datafusion_expr::Volatility::Immutable);
        Self { signature: sig }
    }
}

impl datafusion_expr::ScalarUDFImpl for HmacUdf {
    fn name(&self) -> &str {
        "hmac"
    }

    fn signature(&self) -> &datafusion_expr::Signature {
        &self.signature
    }

    fn return_type(
        &self,
        _arg_types: &[datafusion::datatypes::DataType],
    ) -> datafusion_common::Result<datafusion::datatypes::DataType> {
        // The HMAC result is raw binary MAC bytes — matching Spark's Hmac expression.
        Ok(datafusion::datatypes::DataType::Binary)
    }

    fn invoke_with_args(
        &self,
        args: datafusion_expr::ScalarFunctionArgs,
    ) -> datafusion_common::Result<datafusion::arrow::array::ColumnarValue> {
        let ScalarFunctionArgs { mut args, .. } = args;

        // Validate argument count: must be 2 or 3.
        if args.len() < 2 || args.len() > 3 {
            return Err(datafusion_common::DataFusionError::InvalidArgument(
                format!("hmac: expected 2 or 3 arguments, got {}", args.len()),
            ));
        }

        // Pad missing algorithm argument with the default "SHA-256".
        if args.len() == 2 {
            args.push(datafusion::arrow::array::ColumnarValue::Scalar(
                ScalarValue::Utf8(Some("SHA-256".to_string())),
            ));
        }

        // If all arguments are scalar, the result is a scalar.
        let is_scalar = args
            .iter()
            .all(|arg| matches!(arg, datafusion::arrow::array::ColumnarValue::Scalar(_)));

        // Convert the arguments into arrays of equal length.
        // Scalar arguments are broadcast to the length of the array arguments.
        let arrays = datafusion::arrow::array::ColumnarValue::values_to_arrays(&args)?;

        // Compute the HMAC for each row.
        let result = compute_hmac(&arrays)?;

        if is_scalar {
            // All inputs were scalar: return a scalar result.
            let scalar = ScalarValue::try_from_array(&result, 0)?;
            Ok(datafusion::arrow::array::ColumnarValue::Scalar(scalar))
        } else {
            Ok(datafusion::arrow::array::ColumnarValue::Array(result))
        }
    }
}

/// Returns true if `algorithm` is one of the supported HMAC algorithm names.
fn is_supported_algorithm(algorithm: &str) -> bool {
    matches!(
        algorithm,
        "SHA-224" | "SHA-256" | "SHA-384" | "SHA-512" | "SHA-1" | "MD5"
    )
}

/// Computes the HMAC for each row given the argument arrays.
///
/// `arrays` holds one entry per argument: key, message and algorithm.
/// Scalar arguments are already broadcast to the row count by
/// `ColumnarValue::values_to_arrays`.
fn compute_hmac(arrays: &[ArrayRef]) -> datafusion_common::Result<ArrayRef> {
    // arrays[0] = key, arrays[1] = message, arrays[2] = algorithm.
    let key_values = binary_row_values(&arrays[0])?;
    let message_values = binary_row_values(&arrays[1])?;
    let algorithm_values = algorithm_row_values(&arrays[2])?;

    let mut result_values: Vec<Option<Vec<u8>>> = Vec::with_capacity(key_values.len());

    for i in 0..key_values.len() {
        // NULL algorithm -> NULL result.
        let Some(algorithm) = algorithm_values[i].as_ref() else {
            result_values.push(None);
            continue;
        };
        // An unsupported (non-NULL) algorithm is an error.
        if !is_supported_algorithm(algorithm) {
            return Err(datafusion_common::DataFusionError::InvalidArgument(
                format!(
                    "hmac: unsupported algorithm '{algorithm}'. Supported: SHA-224, SHA-256, SHA-384, SHA-512, SHA-1, MD5"
                ),
            ));
        }
        // NULL key or message -> NULL result.
        if let (Some(key), Some(message)) = (key_values[i].as_deref(), message_values[i].as_deref())
        {
            let result_bytes = hmac_compute(key, message, algorithm)?;
            result_values.push(Some(result_bytes));
        } else {
            result_values.push(None);
        }
    }

    // Build a BinaryArray from the result values.
    let mut builder = BinaryBuilder::new();
    for value in result_values {
        match value {
            Some(bytes) => builder.append_value(bytes),
            None => builder.append_null(),
        }
    }
    let output = builder.finish();
    Ok(Arc::new(output))
}

/// Extracts the key/message bytes for each row.
///
/// The array may hold strings (converted to their UTF-8 bytes), binaries,
/// large binaries, or nulls. Any other value type is an error.
fn binary_row_values(arr: &ArrayRef) -> datafusion_common::Result<Vec<Option<Vec<u8>>>> {
    if let Ok(a) = as_string_array(arr) {
        return Ok(string_array_to_binary_values(a));
    }
    if let Ok(a) = as_binary_array(arr) {
        return Ok(binary_array_to_binary_values(a));
    }
    if let Ok(a) = as_large_binary_array(arr) {
        return Ok(large_binary_array_to_binary_values(a));
    }
    // Null arrays (e.g., produced by broadcasting a NULL scalar) are all null.
    if as_null_array(arr).is_ok() {
        let values: Vec<Option<Vec<u8>>> = (0..arr.len()).map(|_| None).collect();
        return Ok(values);
    }
    Err(datafusion_common::DataFusionError::InvalidArgument(
        "hmac: key and message must be string or binary values".to_string(),
    ))
}

/// Converts the values of a `StringArray` into per-row binary values.
fn string_array_to_binary_values(a: &StringArray) -> Vec<Option<Vec<u8>>> {
    (0..a.len())
        .map(|i| {
            if a.is_null(i) {
                None
            } else {
                Some(a.value(i).as_bytes().to_vec())
            }
        })
        .collect()
}

/// Converts the values of a `BinaryArray` into per-row binary values.
fn binary_array_to_binary_values(a: &BinaryArray) -> Vec<Option<Vec<u8>>> {
    (0..a.len())
        .map(|i| {
            if a.is_null(i) {
                None
            } else {
                Some(a.value(i).to_vec())
            }
        })
        .collect()
}

/// Converts the values of a `LargeBinaryArray` into per-row binary values.
fn large_binary_array_to_binary_values(a: &LargeBinaryArray) -> Vec<Option<Vec<u8>>> {
    (0..a.len())
        .map(|i| {
            if a.is_null(i) {
                None
            } else {
                Some(a.value(i).to_vec())
            }
        })
        .collect()
}

/// Extracts the algorithm name for each row.
///
/// The array may hold strings or nulls. Any other value type is an error.
fn algorithm_row_values(arr: &ArrayRef) -> datafusion_common::Result<Vec<Option<String>>> {
    if let Ok(a) = as_string_array(arr) {
        return Ok(string_array_to_algorithm_names(a));
    }
    if let Ok(a) = as_large_string_array(arr) {
        return Ok(large_string_array_to_algorithm_names(a));
    }
    // Null arrays (e.g., produced by broadcasting a NULL scalar) are all null.
    if as_null_array(arr).is_ok() {
        let values: Vec<Option<String>> = (0..arr.len()).map(|_| None).collect();
        return Ok(values);
    }
    Err(datafusion_common::DataFusionError::InvalidArgument(
        "hmac: algorithm must be a string".to_string(),
    ))
}

/// Converts the values of a `StringArray` into per-row algorithm names.
fn string_array_to_algorithm_names(a: &StringArray) -> Vec<Option<String>> {
    (0..a.len())
        .map(|i| {
            if a.is_null(i) {
                None
            } else {
                Some(a.value(i).to_string())
            }
        })
        .collect()
}

/// Converts the values of a `LargeStringArray` into per-row algorithm names.
fn large_string_array_to_algorithm_names(a: &LargeStringArray) -> Vec<Option<String>> {
    (0..a.len())
        .map(|i| {
            if a.is_null(i) {
                None
            } else {
                Some(a.value(i).to_string())
            }
        })
        .collect()
}

/// Private helper that computes HMAC-SHA*x given key bytes and message bytes.
///
/// Used by both the scalar and array per-row paths in `invoke_with_args`.
/// Supports all 6 supported algorithms: SHA-224, SHA-256, SHA-384, SHA-512, SHA-1, MD5.
/// Does NOT truncate SHA-256 to get SHA-224; uses the actual SHA-224 digest.
fn hmac_compute(
    key_bytes: &[u8],
    msg_bytes: &[u8],
    algorithm: &str,
) -> datafusion_common::Result<Vec<u8>> {
    let result_bytes = match algorithm {
        "SHA-224" => {
            let mut mac = Hmac::<Sha224>::new_from_slice(key_bytes)
                .map_err(|e| datafusion_common::DataFusionError::Internal(e.to_string()))?;
            mac.update(msg_bytes);
            let ct = mac.finalize();
            let result = ct.into_bytes();
            result.as_slice().to_vec()
        }
        "SHA-256" => {
            let mut mac = Hmac::<Sha256>::new_from_slice(key_bytes)
                .map_err(|e| datafusion_common::DataFusionError::Internal(e.to_string()))?;
            mac.update(msg_bytes);
            let ct = mac.finalize();
            let result = ct.into_bytes();
            result.as_slice().to_vec()
        }
        "SHA-384" => {
            let mut mac = Hmac::<Sha384>::new_from_slice(key_bytes)
                .map_err(|e| datafusion_common::DataFusionError::Internal(e.to_string()))?;
            mac.update(msg_bytes);
            let ct = mac.finalize();
            let result = ct.into_bytes();
            result.as_slice().to_vec()
        }
        "SHA-512" => {
            let mut mac = Hmac::<Sha512>::new_from_slice(key_bytes)
                .map_err(|e| datafusion_common::DataFusionError::Internal(e.to_string()))?;
            mac.update(msg_bytes);
            let ct = mac.finalize();
            let result = ct.into_bytes();
            result.as_slice().to_vec()
        }
        "SHA-1" => {
            let mut mac = Hmac::<Sha1>::new_from_slice(key_bytes)
                .map_err(|e| datafusion_common::DataFusionError::Internal(e.to_string()))?;
            mac.update(msg_bytes);
            let ct = mac.finalize();
            let result = ct.into_bytes();
            result.as_slice().to_vec()
        }
        "MD5" => {
            let mut mac = Hmac::<Md5>::new_from_slice(key_bytes)
                .map_err(|e| datafusion_common::DataFusionError::Internal(e.to_string()))?;
            mac.update(msg_bytes);
            let ct = mac.finalize();
            let result = ct.into_bytes();
            result.as_slice().to_vec()
        }
        _ => {
            return Err(datafusion_common::DataFusionError::InvalidArgument(
                format!("hmac: unsupported algorithm '{algorithm}'"),
            ));
        }
    };
    Ok(result_bytes)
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
        ("from_avro", F::unknown("from_avro")),
        ("from_protobuf", F::unknown("from_protobuf")),
        ("equal_null", F::binary_op(Operator::IsNotDistinctFrom)),
        ("hmac", F::custom(hmac_function)),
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
            F::unknown("tuple_difference_double"),
        ),
        (
            "tuple_difference_integer",
            F::unknown("tuple_difference_integer"),
        ),
        (
            "tuple_difference_theta_double",
            F::unknown("tuple_difference_theta_double"),
        ),
        (
            "tuple_difference_theta_integer",
            F::unknown("tuple_difference_theta_integer"),
        ),
        (
            "tuple_intersection_double",
            F::unknown("tuple_intersection_double"),
        ),
        (
            "tuple_intersection_integer",
            F::unknown("tuple_intersection_integer"),
        ),
        (
            "tuple_intersection_theta_double",
            F::unknown("tuple_intersection_theta_double"),
        ),
        (
            "tuple_intersection_theta_integer",
            F::unknown("tuple_intersection_theta_integer"),
        ),
        (
            "tuple_sketch_estimate_double",
            F::unknown("tuple_sketch_estimate_double"),
        ),
        (
            "tuple_sketch_estimate_integer",
            F::unknown("tuple_sketch_estimate_integer"),
        ),
        (
            "tuple_sketch_summary_double",
            F::unknown("tuple_sketch_summary_double"),
        ),
        (
            "tuple_sketch_summary_integer",
            F::unknown("tuple_sketch_summary_integer"),
        ),
        (
            "tuple_sketch_theta_double",
            F::unknown("tuple_sketch_theta_double"),
        ),
        (
            "tuple_sketch_theta_integer",
            F::unknown("tuple_sketch_theta_integer"),
        ),
        ("tuple_union_double", F::unknown("tuple_union_double")),
        ("tuple_union_integer", F::unknown("tuple_union_integer")),
        (
            "tuple_union_theta_double",
            F::unknown("tuple_union_theta_double"),
        ),
        (
            "tuple_union_theta_integer",
            F::unknown("tuple_union_theta_integer"),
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
        ("schema_of_avro", F::unknown("schema_of_avro")),
        ("session_user", F::custom(current_user)),
        ("spark_partition_id", F::udf(PartitionId::new())),
        ("to_avro", F::unknown("to_avro")),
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
