// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::functions::expr_fn;
use datafusion::functions::regex::expr_fn as regex_fn;
use datafusion::functions::regex::regexpcount::RegexpCountFunc;
use datafusion_common::types::NativeType;
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::{ExprSchemable, HigherOrderUDF, ScalarUDF, cast, expr, lit, try_cast, when};
use datafusion_functions_nested::expr_fn::array_element;
use datafusion_spark::function::math::expr_fn as math_fn;
use datafusion_spark::function::string::elt::SparkElt;
use datafusion_spark::function::string::expr_fn as string_fn;
use datafusion_spark::function::string::format_string::FormatStringFunc;
use datafusion_spark::function::string::length::SparkLengthFunc;
use regex_syntax::hir::Look;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use sail_function::scalar::conversion::to_string::ToUtf8;
use sail_function::scalar::string::base32::{FromBase32, ToBase32};
use sail_function::scalar::string::base64::{Base64, Unbase64};
use sail_function::scalar::string::btrim::BTrimFunc;
use sail_function::scalar::string::concat_ws::ConcatWs;
use sail_function::scalar::string::encode_decode::{Decode, Encode};
use sail_function::scalar::string::format_number::FormatNumber;
use sail_function::scalar::string::jaro_winkler::JaroWinklerSimilarity;
use sail_function::scalar::string::length::{BitLength, OctetLength};
use sail_function::scalar::string::levenshtein::Levenshtein;
use sail_function::scalar::string::lower::LowerFunc;
use sail_function::scalar::string::ltrim::LtrimFunc;
use sail_function::scalar::string::make_valid_utf8::MakeValidUtf8;
use sail_function::scalar::string::mask::Mask;
use sail_function::scalar::string::quote::Quote;
use sail_function::scalar::string::randstr::Randstr;
use sail_function::scalar::string::regexp_extract_all::{RegexpExtract, RegexpExtractAll};
use sail_function::scalar::string::regexp_instr::RegexpInstr;
use sail_function::scalar::string::replace::ReplaceFunc;
use sail_function::scalar::string::rtrim::RtrimFunc;
use sail_function::scalar::string::sentences::Sentences;
use sail_function::scalar::string::soundex::Soundex;
use sail_function::scalar::string::split::Split;
use sail_function::scalar::string::to_binary::{ToBinary, TryToBinary};
use sail_function::scalar::string::to_char::ToChar;
use sail_function::scalar::string::to_number::ToNumber;
use sail_function::scalar::string::upper::UpperFunc;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{FunctionContextInput, ScalarFunction, ScalarFunctionInput};
use crate::function::scalar::datetime::date_format;
use crate::function::scalar::lambda::lambda_with_fresh_parameter;

fn is_single_capture_extract(pattern: &expr::Expr, replacement: &expr::Expr) -> bool {
    let (expr::Expr::Literal(pattern, _), expr::Expr::Literal(replacement, _)) =
        (pattern, replacement)
    else {
        return false;
    };
    let (Some(pattern), Some("$1")) = (
        pattern.try_as_str().flatten(),
        replacement.try_as_str().flatten(),
    ) else {
        return false;
    };
    if !pattern.starts_with('^') {
        return false;
    }
    let Some(short_pattern) = pattern.strip_suffix(".*$") else {
        return false;
    };

    // Absolute start anchoring makes global and single replacement equivalent.
    regex_syntax::parse(short_pattern).is_ok_and(|pattern| {
        let properties = pattern.properties();
        properties.look_set_prefix().contains(Look::Start)
            && properties.explicit_captures_len() == 1
    })
}

fn regexp_replace(string: expr::Expr, pattern: expr::Expr, replacement: expr::Expr) -> expr::Expr {
    if is_single_capture_extract(&pattern, &replacement) {
        regex_fn::regexp_replace(string, pattern, lit("${1}"), None)
    } else {
        regex_fn::regexp_replace(string, pattern, replacement, Some(lit("g")))
    }
}

fn regexp_substr(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let (string, pattern) = input
        .arguments
        .two()
        .map_err(|_| PlanError::invalid("regexp_substr requires 2 arguments"))?;
    let wrapped_pattern = expr_fn::concat_ws(lit(""), vec![lit("("), pattern, lit(")")]);
    let matches = regex_fn::regexp_match(string, wrapped_pattern, None);
    Ok(array_element(matches, lit(1i64)))
}

fn regexp_instr(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let (string, pattern, index) = match input.arguments.len() {
        2 => {
            let (string, pattern) = input.arguments.two()?;
            (string, pattern, lit(0i32))
        }
        3 => input.arguments.three()?,
        _ => {
            return Err(PlanError::analysis(
                "regexp_instr requires 2 or 3 arguments",
            ));
        }
    };
    let schema = input.function_context.schema;
    for arg in [&string, &pattern] {
        if arg.get_type(schema)?.is_nested() {
            return Err(PlanError::analysis(
                "regexp_instr requires string arguments",
            ));
        }
    }
    let index_type = index.get_type(schema)?;
    if !(index_type.is_numeric() || index_type.is_string() || index_type.is_null()) {
        return Err(PlanError::analysis(
            "regexp_instr requires an integer index",
        ));
    }
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let index = if index_type.is_string() && !ansi_mode {
        ScalarUDF::from(CastStringToInt32::new()).call(vec![index])
    } else {
        // ANSI conversion is deferred until the search arguments are evaluated.
        // Non-ANSI numeric narrowing preserves NULLs, and the converted value is unused.
        index
    };
    Ok(expr::Expr::HigherOrderFunction(
        expr::HigherOrderFunction::new(
            Arc::new(HigherOrderUDF::new_from_impl(RegexpInstr::new(ansi_mode))),
            vec![
                cast(string, DataType::Utf8),
                cast(pattern, DataType::Utf8),
                lambda_with_fresh_parameter(index, "_regexp_instr")?,
            ],
        ),
    ))
}

fn substr(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        mut arguments,
        function_context,
    } = input;
    let length_opt = (arguments.len() == 3).then(|| arguments.pop()).flatten();
    let (string, position) = arguments
        .two()
        .map_err(|_| PlanError::invalid("substr requires 2 or 3 arguments"))?;
    let string = cast_to_logical_string_or_try(string, function_context.schema, false)?;
    // Spark uses 1-based indexing, but treats pos=0 the same as pos=1 (start of string).
    // For negative positions, Spark counts from the end of the string.
    // DataFusion follows the SQL standard where pos=0 reduces the effective length by 1,
    // and pos<0 reduces even more. We convert Spark's semantics to DataFusion's:
    // - pos > 0: use as-is (1-based from start)
    // - pos = 0: use 1 (same behavior as pos=1 in Spark)
    // - pos < 0: use greatest(char_length(str) + pos + 1, 1) (absolute position from end)
    // For literal positive positions (the common case), we skip the CASE WHEN to keep plans clean.
    let position = match &position {
        expr::Expr::Literal(ScalarValue::Int64(Some(n)), _) if *n > 0 => position,
        expr::Expr::Literal(ScalarValue::Int32(Some(n)), _) if *n > 0 => position,
        expr::Expr::Literal(ScalarValue::Int64(Some(0)), _)
        | expr::Expr::Literal(ScalarValue::Int32(Some(0)), _) => lit(1i64),
        _ => when(position.clone().gt(lit(0i64)), position.clone())
            .when(position.clone().eq(lit(0i64)), lit(1i64))
            .otherwise(expr_fn::greatest(vec![
                cast(expr_fn::char_length(string.clone()), DataType::Int64)
                    + position.clone()
                    + lit(1i64),
                lit(1i64),
            ]))?,
    };
    let substr_res = match length_opt {
        Some(length) => expr_fn::substring(string, position, length),
        None => expr_fn::substr(string, position),
    };
    // TODO: Spark client throws "UNEXPECTED EXCEPTION: ArrowInvalid('Unrecognized type: 24')"
    //  when the return type is Utf8View.
    Ok(cast(substr_res, DataType::Utf8))
}

fn overlay(mut args: Vec<expr::Expr>) -> PlanResult<expr::Expr> {
    if args.len() == 4
        && matches!(
            args[3],
            expr::Expr::Literal(ScalarValue::Int64(Some(-1)), _)
                | expr::Expr::Literal(ScalarValue::Int32(Some(-1)), _)
        )
    {
        args.pop();
    }
    Ok(expr_fn::overlay(args))
}

fn position(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        mut arguments,
        function_context,
    } = input;
    let start_opt = (arguments.len() == 3).then(|| arguments.pop()).flatten();
    let (substr, str) = arguments
        .into_iter()
        .map(|expr| cast_to_logical_string_or_try(expr, function_context.schema, false))
        .collect::<PlanResult<Vec<_>>>()?
        .two()
        .map_err(|_| PlanError::invalid("position requires 2 or 3 arguments"))?;
    Ok(match start_opt {
        Some(start) => {
            let str_from_pos = expr_fn::substr(str, start.clone());
            let pos = expr_fn::strpos(str_from_pos, substr);
            when(start.clone().lt_eq(lit(0)), lit(0))
                .when(pos.clone().eq(lit(0)), lit(0))
                .when(pos.clone().gt(lit(0)), start + pos - lit(1))
                .end()?
        }
        None => expr_fn::strpos(str, substr),
    })
}

fn space(n: expr::Expr) -> expr::Expr {
    expr_fn::repeat(lit(" "), n)
}

fn replace(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        mut arguments,
        function_context,
    } = input;
    let replacement = (arguments.len() == 3)
        .then(|| arguments.pop())
        .flatten()
        .unwrap_or_else(|| lit(""));
    let (str, substr) = arguments
        .two()
        .map_err(|_| PlanError::invalid("replace requires 2 or 3 arguments"))?;
    let arguments = [str, substr, replacement]
        .into_iter()
        .map(|arg| implicit_string_argument(arg, &function_context))
        .collect::<PlanResult<Vec<_>>>()?;
    Ok(ScalarUDF::from(ReplaceFunc::new()).call(arguments))
}

/// Like Spark's `upper` and `lower`, binary input becomes a string with each invalid UTF-8
/// sequence replaced by U+FFFD, and non-null input stays non-null.
fn case_conversion_argument(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let arg = input.arguments.one()?;
    match arg.get_type(schema)? {
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => {
            Ok(ScalarUDF::from(MakeValidUtf8::preserving_nullability()).call(vec![arg]))
        }
        _ => cast_to_logical_string_or_try(arg, schema, false),
    }
}

fn lower(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    Ok(ScalarUDF::from(LowerFunc::new()).call(vec![case_conversion_argument(input)?]))
}

fn upper(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    Ok(ScalarUDF::from(UpperFunc::new()).call(vec![case_conversion_argument(input)?]))
}

fn startswith(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    in_str_str_out_bool(expr_fn::starts_with)(input)
}

fn endswith(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    in_str_str_out_bool(expr_fn::ends_with)(input)
}

fn contains(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    in_str_str_out_bool(expr_fn::contains)(input)
}

/// Spark measures the character length of string data and the byte length of binary data,
/// so binary must reach the function as-is. Any other type is measured as its string form,
/// via the Spark-compatible cast rather than the Arrow one, which renders a timestamp with
/// a time zone suffix. Collections have no string form in Spark and are rejected.
fn length_argument(input: ScalarFunctionInput, name: &str) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let arg = arguments.one()?;
    let data_type = arg.get_type(function_context.schema)?;
    match data_type {
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView => Ok(arg),
        DataType::FixedSizeBinary(_) => Ok(cast(arg, DataType::Binary)),
        DataType::Null => Ok(cast(arg, DataType::Utf8)),
        DataType::List(_)
        | DataType::LargeList(_)
        | DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::FixedSizeList(_, _)
        | DataType::Struct(_)
        | DataType::Map(_, _)
        | DataType::Union(_, _) => Err(PlanError::invalid(format!(
            "`{name}` does not support {data_type} input"
        ))),
        _ => Ok(ScalarUDF::from(
            ToUtf8::new()
                .with_timezone(Some(function_context.plan_config.session_timezone.clone())),
        )
        .call(vec![arg])),
    }
}

fn length(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let arg = length_argument(input, "length")?;
    Ok(ScalarUDF::from(SparkLengthFunc::new()).call(vec![arg]))
}

fn bit_length(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let arg = length_argument(input, "bit_length")?;
    Ok(ScalarUDF::from(BitLength::new()).call(vec![arg]))
}

fn octet_length(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let arg = length_argument(input, "octet_length")?;
    Ok(ScalarUDF::from(OctetLength::new()).call(vec![arg]))
}

fn ascii(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    in_str_out_i32(expr_fn::ascii)(input)
}

fn btrim(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let arguments = input
        .arguments
        .into_iter()
        .map(|arg| implicit_string_argument(arg, &input.function_context))
        .collect::<PlanResult<Vec<_>>>()?;
    Ok(ScalarUDF::from(BTrimFunc::new()).call(arguments))
}

/// `trim`, `ltrim` and `rtrim` take the trim string first, unlike the native functions.
fn trim_function(
    func: impl Fn(Vec<expr::Expr>) -> expr::Expr + Send + Sync + 'static,
) -> impl Fn(ScalarFunctionInput) -> PlanResult<expr::Expr> + Send + Sync + 'static {
    move |input: ScalarFunctionInput| {
        let ScalarFunctionInput {
            arguments,
            function_context,
        } = input;
        let arguments = arguments
            .into_iter()
            .rev()
            .map(|arg| implicit_string_argument(arg, &function_context))
            .collect::<PlanResult<Vec<_>>>()?;
        Ok(func(arguments))
    }
}

/// Spark implicitly casts an atomic argument of a string function, such as `trim` or `replace`,
/// to a string in both ANSI modes (`ImplicitCastInputTypes`, where `Cast.canANSIStoreAssign`
/// accepts any atomic type for a string). A value is cast like `CAST(value AS STRING)`, and binary
/// is cast like it is for `upper` and `lower`. Nested values are left as they are, so the function
/// signature rejects them like Spark does.
fn implicit_string_argument(
    arg: expr::Expr,
    function_context: &FunctionContextInput,
) -> PlanResult<expr::Expr> {
    let schema = function_context.schema;
    let (_, field) = arg.to_field(schema)?;
    Ok(match NativeType::from(field.data_type()) {
        NativeType::Null
        | NativeType::String
        | NativeType::List(_)
        | NativeType::FixedSizeList(_, _)
        | NativeType::Struct(_)
        | NativeType::Union(_)
        | NativeType::Map(_) => arg,
        NativeType::Binary => cast_to_logical_string_or_try(arg, schema, false)?,
        NativeType::FixedSizeBinary(_) => cast(cast(arg, DataType::Binary), DataType::Utf8),
        _ => {
            // TODO: Match Spark's scientific notation for non-ANSI decimals
            //  once the shared numeric formatter supports it.
            let mut arguments = vec![arg];
            if let Some(interval) = field
                .metadata()
                .get(sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY)
            {
                // Physical expression serialization does not preserve intermediate field metadata.
                arguments.push(lit(interval.clone()));
            }
            ScalarUDF::new_from_impl(
                ToUtf8::new()
                    .with_timezone(Some(function_context.plan_config.session_timezone.clone())),
            )
            .call(arguments)
        }
    })
}

fn cast_to_logical_string_or_try(
    arg: expr::Expr,
    schema: &DFSchema,
    is_try: bool,
) -> PlanResult<expr::Expr> {
    let data_type = match arg.get_type(schema)? {
        DataType::LargeBinary | DataType::LargeUtf8 => DataType::LargeUtf8,
        DataType::Utf8View => DataType::Utf8View,
        _ => DataType::Utf8,
    };
    Ok(if is_try {
        try_cast(arg, data_type)
    } else {
        cast(arg, data_type)
    })
}

fn validate_utf8_or_try(input: ScalarFunctionInput, is_try: bool) -> PlanResult<expr::Expr> {
    cast_to_logical_string_or_try(
        input.arguments.one()?,
        input.function_context.schema,
        is_try,
    )
}

fn validate_utf8(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    validate_utf8_or_try(input, false)
}

fn try_validate_utf8(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    validate_utf8_or_try(input, true)
}

fn is_valid_utf8(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    Ok(try_validate_utf8(input)?.is_not_null())
}

fn in_str_str_out_bool(
    func: impl Fn(expr::Expr, expr::Expr) -> expr::Expr,
) -> impl Fn(ScalarFunctionInput) -> PlanResult<expr::Expr> {
    move |input: ScalarFunctionInput| {
        let (arg1, arg2) = input
            .arguments
            .into_iter()
            .map(|expr| cast_to_logical_string_or_try(expr, input.function_context.schema, false))
            .collect::<PlanResult<Vec<_>>>()?
            .two()?;
        Ok(func(arg1, arg2))
    }
}

fn in_str_out_i32(
    func: impl Fn(expr::Expr) -> expr::Expr,
) -> impl Fn(ScalarFunctionInput) -> PlanResult<expr::Expr> {
    move |input: ScalarFunctionInput| Ok(cast(func(validate_utf8(input)?), DataType::Int32))
}

fn unwrap_scalar_value(scalar: &ScalarValue) -> &ScalarValue {
    match scalar {
        ScalarValue::Dictionary(_, inner) | ScalarValue::RunEndEncoded(_, _, inner) => {
            unwrap_scalar_value(inner.as_ref())
        }
        other => other,
    }
}

/// Dispatch for `to_char(expr, format)` and its alias `to_varchar`, following Spark's
/// `ToCharacterBuilder`: datetime and time input formats like `date_format`, binary input is
/// converted to a base64, hexadecimal, or UTF-8 string, and any other input is
/// formatted as a decimal value according to a number format.
fn to_char(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let (value, format) = arguments
        .two()
        .map_err(|_| PlanError::invalid("to_char requires 2 arguments"))?;
    let val_dt = value.get_type(function_context.schema)?;
    let val_raw = unwrap_dictionary_and_ree(&val_dt);
    match val_raw {
        DataType::Date32
        | DataType::Date64
        | DataType::Timestamp(_, _)
        | DataType::Time32(_)
        | DataType::Time64(_) => date_format(value, format, &function_context),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => {
            let unpacked_val = if &val_dt == val_raw {
                value
            } else {
                cast(value, val_raw.clone())
            };
            // Spark requires a foldable format for binary input since the format
            // determines the conversion function.
            let expr::Expr::Literal(scalar, _) = &format else {
                return Err(PlanError::invalid(
                    "to_char: the `format` parameter must be a string literal for binary input",
                ));
            };
            match unwrap_scalar_value(scalar).try_as_str() {
                Some(Some(name)) => match name.trim().to_lowercase().as_str() {
                    "base64" => Ok(ScalarUDF::from(Base64::new()).call(vec![unpacked_val])),
                    "hex" => Ok(math_fn::hex(unpacked_val)),
                    "utf-8" => {
                        let fmt_dt = format.get_type(function_context.schema)?;
                        let unpacked_fmt = if &fmt_dt == unwrap_dictionary_and_ree(&fmt_dt) {
                            format
                        } else {
                            cast(format, DataType::Utf8)
                        };
                        Ok(ScalarUDF::from(Decode::new()).call(vec![unpacked_val, unpacked_fmt]))
                    }
                    invalid => Err(PlanError::invalid(format!(
                        "to_char: the value of the `format` parameter expects one of binary formats 'base64', 'hex', 'utf-8', but got '{invalid}'"
                    ))),
                },
                Some(None) => Err(PlanError::invalid(
                    "to_char: the `format` parameter expects a non-NULL value for binary input",
                )),
                None => Err(PlanError::invalid(
                    "to_char: the `format` parameter must be a string literal for binary input",
                )),
            }
        }
        _ => {
            let value = match val_raw {
                DataType::Decimal32(p, s) | DataType::Decimal64(p, s) => {
                    cast(value, DataType::Decimal128(*p, *s))
                }
                _ if &val_dt != val_raw => cast(value, val_raw.clone()),
                _ => value,
            };
            let fmt_dt = format.get_type(function_context.schema)?;
            let fmt_raw = unwrap_dictionary_and_ree(&fmt_dt);
            let format = if &fmt_dt != fmt_raw {
                cast(format, fmt_raw.clone())
            } else {
                format
            };
            let ansi_mode = function_context.plan_config.ansi_mode;
            Ok(ScalarUDF::from(ToChar::new(ansi_mode)).call(vec![value, format]))
        }
    }
}

pub(super) fn list_built_in_string_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("ascii", F::custom(ascii)),
        ("base64", F::udf(Base64::new())),
        ("bit_length", F::custom(bit_length)),
        ("btrim", F::custom(btrim)),
        ("char", F::unary(expr_fn::chr)),
        ("char_length", F::custom(length)),
        ("character_length", F::custom(length)),
        ("chr", F::unary(expr_fn::chr)),
        ("collate", F::unknown("collate")),
        ("collation", F::unknown("collation")),
        ("concat_ws", F::udf(ConcatWs::new())),
        ("contains", F::custom(contains)),
        ("decode", F::udf(Decode::new())),
        ("elt", F::udf(SparkElt::new())),
        ("encode", F::udf(Encode::new())),
        ("endswith", F::custom(endswith)),
        ("find_in_set", F::binary(expr_fn::find_in_set)),
        ("format_number", F::udf(FormatNumber::new())),
        ("format_string", F::udf(FormatStringFunc::new())),
        ("from_base32", F::udf(FromBase32::new())),
        ("initcap", F::unary(expr_fn::initcap)),
        (
            "instr",
            F::custom(|input| match input.arguments.len() {
                2 => {
                    let (string, substring) = input.arguments.two()?;
                    Ok(expr_fn::instr(string, substring))
                }
                3 | 4 => Err(PlanError::todo("function: instr with start or occurrence")),
                _ => Err(PlanError::invalid("instr requires 2, 3, or 4 arguments")),
            }),
        ),
        ("is_valid_utf8", F::custom(is_valid_utf8)),
        (
            "jaro_winkler_similarity",
            F::udf(JaroWinklerSimilarity::new()),
        ),
        ("lcase", F::custom(lower)),
        ("left", F::binary(expr_fn::left)),
        ("len", F::custom(length)),
        ("length", F::custom(length)),
        ("levenshtein", F::udf(Levenshtein::new())),
        ("locate", F::custom(position)),
        ("lower", F::custom(lower)),
        ("lpad", F::var_arg(expr_fn::lpad)),
        (
            "ltrim",
            F::custom(trim_function(|args| {
                ScalarUDF::from(LtrimFunc::new()).call(args)
            })),
        ),
        ("luhn_check", F::unary(string_fn::luhn_check)),
        ("make_valid_utf8", F::udf(MakeValidUtf8::new())),
        ("mask", F::udf(Mask::new())),
        ("octet_length", F::custom(octet_length)),
        ("overlay", F::var_arg(overlay)),
        ("position", F::custom(position)),
        ("printf", F::udf(FormatStringFunc::new())),
        ("quote", F::udf(Quote::new())),
        ("randstr", F::udf(Randstr::new())),
        ("regexp_count", F::udf(RegexpCountFunc::new())),
        ("regexp_extract", F::udf(RegexpExtract::new())),
        ("regexp_extract_all", F::udf(RegexpExtractAll::new())),
        ("regexp_instr", F::custom(regexp_instr)),
        ("regexp_replace", F::ternary(regexp_replace)),
        ("regexp_substr", F::custom(regexp_substr)),
        ("repeat", F::binary(expr_fn::repeat)),
        ("replace", F::custom(replace)),
        ("right", F::binary(expr_fn::right)),
        ("rpad", F::var_arg(expr_fn::rpad)),
        (
            "rtrim",
            F::custom(trim_function(|args| {
                ScalarUDF::from(RtrimFunc::new()).call(args)
            })),
        ),
        ("sentences", F::udf(Sentences::new())),
        ("soundex", F::udf(Soundex::new())),
        ("space", F::unary(space)),
        ("split", F::udf(Split::new())),
        ("split_part", F::ternary(expr_fn::split_part)),
        ("startswith", F::custom(startswith)),
        ("substr", F::custom(substr)),
        ("substring", F::custom(substr)),
        ("substring_index", F::ternary(expr_fn::substr_index)),
        ("to_base32", F::udf(ToBase32::new())),
        ("to_binary", F::udf(ToBinary::new())),
        ("to_char", F::custom(to_char)),
        ("to_number", F::udf(ToNumber::new(false))),
        ("to_varchar", F::custom(to_char)),
        ("translate", F::ternary(expr_fn::translate)),
        (
            "trim",
            F::custom(trim_function(|args| {
                ScalarUDF::from(BTrimFunc::new()).call(args)
            })),
        ),
        ("try_to_binary", F::udf(TryToBinary::new())),
        ("try_to_number", F::udf(ToNumber::new(true))),
        ("try_validate_utf8", F::custom(try_validate_utf8)),
        ("ucase", F::custom(upper)),
        ("unbase64", F::udf(Unbase64::new())),
        ("upper", F::custom(upper)),
        ("validate_utf8", F::custom(validate_utf8)),
        ("strpos", F::binary(expr_fn::strpos)),
    ]
}
