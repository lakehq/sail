// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::DataType;
use datafusion::functions::regex::regexpcount::RegexpCountFunc;
use datafusion_common::ScalarValue;
use datafusion_common::types::NativeType;
use datafusion_expr::{HigherOrderUDF, ScalarUDF};
use datafusion_spark::function::string::elt::SparkElt;
use datafusion_spark::function::string::format_string::FormatStringFunc;
use datafusion_spark::function::string::length::SparkLengthFunc;
use regex_syntax::hir::Look;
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

use crate::catalog::common::{FunctionContextInput, ScalarFunction, ScalarFunctionInput};
use crate::catalog::error::{PlanError, PlanResult};
use crate::catalog::scalar::datetime::date_format;
use crate::catalog::scalar::lambda::lambda_with_fresh_parameter;
use crate::expr::{
    FunctionExpr, TypeEvalContext, call_higher_order, call_udf, cast, lit, try_cast, udf_fn, when,
};

fn is_single_capture_extract(
    pattern: &FunctionExpr,
    replacement: &FunctionExpr,
    ctx: &TypeEvalContext<'_>,
) -> bool {
    let (Some(pattern), Some("$1")) =
        (pattern.as_str_literal(ctx), replacement.as_str_literal(ctx))
    else {
        return false;
    };
    if !pattern.starts_with('^') {
        return false;
    }
    let Some(short_pattern) = pattern.strip_suffix(".*$") else {
        return false;
    };

    regex_syntax::parse(short_pattern).is_ok_and(|pattern| {
        let properties = pattern.properties();
        properties.look_set_prefix().contains(Look::Start)
            && properties.explicit_captures_len() == 1
    })
}

fn regexp_replace(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let (string, pattern, replacement) = input.arguments.three()?;
    if is_single_capture_extract(&pattern, &replacement, input.function_context.type_ctx) {
        Ok(udf_fn::regexp_replace(vec![string, pattern, lit("${1}")]))
    } else {
        Ok(udf_fn::regexp_replace(vec![
            string,
            pattern,
            replacement,
            lit("g"),
        ]))
    }
}

fn regexp_substr(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let (string, pattern) = input
        .arguments
        .two()
        .map_err(|_| PlanError::invalid("regexp_substr requires 2 arguments"))?;
    let wrapped_pattern = udf_fn::concat_ws(lit(""), vec![lit("("), pattern, lit(")")]);
    let matches = udf_fn::regexp_match(vec![string, wrapped_pattern]);
    Ok(udf_fn::array_element(matches, lit(1i64)))
}

fn regexp_instr(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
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
    let ctx = input.function_context.type_ctx;
    for arg in [&string, &pattern] {
        if arg.data_type(ctx)?.is_nested() {
            return Err(PlanError::analysis(
                "regexp_instr requires string arguments",
            ));
        }
    }
    let index_type = index.data_type(ctx)?;
    if !(index_type.is_numeric() || index_type.is_string() || index_type.is_null()) {
        return Err(PlanError::analysis(
            "regexp_instr requires an integer index",
        ));
    }
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let index = if index_type.is_string() && !ansi_mode {
        call_udf(ScalarUDF::from(CastStringToInt32::new()), vec![index])
    } else {
        index
    };
    Ok(call_higher_order(
        HigherOrderUDF::new_from_impl(RegexpInstr::new(ansi_mode)),
        vec![
            cast(string, DataType::Utf8),
            cast(pattern, DataType::Utf8),
            lambda_with_fresh_parameter(index, "_regexp_instr"),
        ],
    ))
}

fn substr(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let ScalarFunctionInput {
        mut arguments,
        function_context,
    } = input;
    let ctx = function_context.type_ctx;
    let length_opt = (arguments.len() == 3).then(|| arguments.pop()).flatten();
    let (string, position) = arguments
        .two()
        .map_err(|_| PlanError::invalid("substr requires 2 or 3 arguments"))?;
    let string = cast_to_logical_string_or_try(string, ctx, false)?;
    let position = match position.as_literal(ctx) {
        Some(ScalarValue::Int64(Some(n))) if *n > 0 => position,
        Some(ScalarValue::Int32(Some(n))) if *n > 0 => position,
        Some(ScalarValue::Int64(Some(0))) | Some(ScalarValue::Int32(Some(0))) => lit(1i64),
        _ => when(position.clone().gt(lit(0i64)), position.clone())
            .when(position.clone().eq(lit(0i64)), lit(1i64))
            .otherwise(udf_fn::greatest(vec![
                cast(udf_fn::character_length(string.clone()), DataType::Int64)
                    + position
                    + lit(1i64),
                lit(1i64),
            ]))?,
    };
    let substr_res = match length_opt {
        Some(length) => udf_fn::substring(string, position, length),
        None => udf_fn::substr(string, position),
    };
    Ok(cast(substr_res, DataType::Utf8))
}

fn overlay(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let mut args = input.arguments;
    let ctx = input.function_context.type_ctx;
    if args.len() == 4
        && matches!(
            args[3].as_literal(ctx),
            Some(ScalarValue::Int64(Some(-1)) | ScalarValue::Int32(Some(-1)))
        )
    {
        args.pop();
    }
    Ok(udf_fn::overlay(args))
}

fn position(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let ScalarFunctionInput {
        mut arguments,
        function_context,
    } = input;
    let ctx = function_context.type_ctx;
    let start_opt = (arguments.len() == 3).then(|| arguments.pop()).flatten();
    let (substr, str_val) = arguments
        .into_iter()
        .map(|expr| cast_to_logical_string_or_try(expr, ctx, false))
        .collect::<PlanResult<Vec<_>>>()?
        .two()
        .map_err(|_| PlanError::invalid("position requires 2 or 3 arguments"))?;
    Ok(match start_opt {
        Some(start) => {
            let str_from_pos = udf_fn::substr(str_val, start.clone());
            let pos = udf_fn::strpos(str_from_pos, substr);
            when(start.clone().lt_eq(lit(0)), lit(0))
                .when(pos.clone().eq(lit(0)), lit(0))
                .when(pos.clone().gt(lit(0)), start + pos - lit(1))
                .end()?
        }
        None => udf_fn::strpos(str_val, substr),
    })
}

fn space(n: FunctionExpr) -> FunctionExpr {
    udf_fn::repeat(lit(" "), n)
}

fn replace(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let ScalarFunctionInput {
        mut arguments,
        function_context,
    } = input;
    let replacement = (arguments.len() == 3)
        .then(|| arguments.pop())
        .flatten()
        .unwrap_or_else(|| lit(""));
    let (str_val, substr) = arguments
        .two()
        .map_err(|_| PlanError::invalid("replace requires 2 or 3 arguments"))?;
    let arguments = [str_val, substr, replacement]
        .into_iter()
        .map(|arg| implicit_string_argument(arg, &function_context))
        .collect::<PlanResult<Vec<_>>>()?;
    Ok(call_udf(ScalarUDF::from(ReplaceFunc::new()), arguments))
}

fn case_conversion_argument(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let ctx = input.function_context.type_ctx;
    let arg = input.arguments.one()?;
    match arg.data_type(ctx)? {
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => Ok(call_udf(
            ScalarUDF::from(MakeValidUtf8::preserving_nullability()),
            vec![arg],
        )),
        _ => cast_to_logical_string_or_try(arg, ctx, false),
    }
}

fn lower(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    Ok(call_udf(
        ScalarUDF::from(LowerFunc::new()),
        vec![case_conversion_argument(input)?],
    ))
}

fn upper(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    Ok(call_udf(
        ScalarUDF::from(UpperFunc::new()),
        vec![case_conversion_argument(input)?],
    ))
}

fn startswith(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    in_str_str_out_bool(udf_fn::starts_with)(input)
}

fn endswith(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    in_str_str_out_bool(udf_fn::ends_with)(input)
}

fn contains(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    in_str_str_out_bool(udf_fn::contains)(input)
}

fn length_argument(input: ScalarFunctionInput, name: &str) -> PlanResult<FunctionExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let arg = arguments.one()?;
    let field = arg.infer_field(function_context.type_ctx)?;
    let data_type = field.data_type().clone();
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
        _ => {
            let mut arguments = vec![arg];
            if let Some(interval) = field
                .metadata()
                .get(sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY)
            {
                arguments.push(lit(interval.clone()));
            }
            Ok(call_udf(
                ScalarUDF::from(
                    ToUtf8::new()
                        .with_timezone(Some(function_context.plan_config.session_timezone.clone())),
                ),
                arguments,
            ))
        }
    }
}

fn length(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let arg = length_argument(input, "length")?;
    Ok(call_udf(ScalarUDF::from(SparkLengthFunc::new()), vec![arg]))
}

fn bit_length(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let arg = length_argument(input, "bit_length")?;
    Ok(call_udf(ScalarUDF::from(BitLength::new()), vec![arg]))
}

fn octet_length(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let arg = length_argument(input, "octet_length")?;
    Ok(call_udf(ScalarUDF::from(OctetLength::new()), vec![arg]))
}

fn ascii(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    in_str_out_i32(udf_fn::ascii)(input)
}

fn btrim(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let arguments = input
        .arguments
        .into_iter()
        .map(|arg| implicit_string_argument(arg, &input.function_context))
        .collect::<PlanResult<Vec<_>>>()?;
    Ok(call_udf(ScalarUDF::from(BTrimFunc::new()), arguments))
}

fn trim_function(
    func: impl Fn(Vec<FunctionExpr>) -> FunctionExpr + Send + Sync + 'static,
) -> impl Fn(ScalarFunctionInput) -> PlanResult<FunctionExpr> + Send + Sync + 'static {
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

fn implicit_string_argument(
    arg: FunctionExpr,
    function_context: &FunctionContextInput,
) -> PlanResult<FunctionExpr> {
    let ctx = function_context.type_ctx;
    let field = arg.infer_field(ctx)?;
    Ok(match NativeType::from(field.data_type()) {
        NativeType::Null
        | NativeType::String
        | NativeType::List(_)
        | NativeType::FixedSizeList(_, _)
        | NativeType::Struct(_)
        | NativeType::Union(_)
        | NativeType::Map(_) => arg,
        NativeType::Binary => cast_to_logical_string_or_try(arg, ctx, false)?,
        NativeType::FixedSizeBinary(_) => cast(cast(arg, DataType::Binary), DataType::Utf8),
        _ => {
            let mut arguments = vec![arg];
            if let Some(interval) = field
                .metadata()
                .get(sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY)
            {
                arguments.push(lit(interval.clone()));
            }
            call_udf(
                ScalarUDF::new_from_impl(
                    ToUtf8::new()
                        .with_timezone(Some(function_context.plan_config.session_timezone.clone())),
                ),
                arguments,
            )
        }
    })
}

fn cast_to_logical_string_or_try(
    arg: FunctionExpr,
    ctx: &TypeEvalContext<'_>,
    is_try: bool,
) -> PlanResult<FunctionExpr> {
    let data_type = match arg.data_type(ctx)? {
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

fn validate_utf8_or_try(input: ScalarFunctionInput, is_try: bool) -> PlanResult<FunctionExpr> {
    cast_to_logical_string_or_try(
        input.arguments.one()?,
        input.function_context.type_ctx,
        is_try,
    )
}

fn validate_utf8(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    validate_utf8_or_try(input, false)
}

fn try_validate_utf8(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    validate_utf8_or_try(input, true)
}

fn is_valid_utf8(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    Ok(try_validate_utf8(input)?.is_not_null())
}

fn in_str_str_out_bool(
    func: impl Fn(FunctionExpr, FunctionExpr) -> FunctionExpr,
) -> impl Fn(ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    move |input: ScalarFunctionInput| {
        let ctx = input.function_context.type_ctx;
        let (arg1, arg2) = input
            .arguments
            .into_iter()
            .map(|expr| cast_to_logical_string_or_try(expr, ctx, false))
            .collect::<PlanResult<Vec<_>>>()?
            .two()?;
        Ok(func(arg1, arg2))
    }
}

fn in_str_out_i32(
    func: impl Fn(FunctionExpr) -> FunctionExpr,
) -> impl Fn(ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    move |input: ScalarFunctionInput| Ok(cast(func(validate_utf8(input)?), DataType::Int32))
}

fn to_char(input: ScalarFunctionInput) -> PlanResult<FunctionExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let ctx = function_context.type_ctx;
    let (value, format) = arguments
        .two()
        .map_err(|_| PlanError::invalid("to_char requires 2 arguments"))?;
    match value.data_type(ctx)? {
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => {
            date_format(value, format, &function_context)
        }
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => {
            let Some(scalar) = format.as_literal(ctx) else {
                return Err(PlanError::invalid(
                    "to_char: the `format` parameter must be a string literal for binary input",
                ));
            };
            match scalar.try_as_str() {
                Some(Some(name)) => match name.trim().to_lowercase().as_str() {
                    "base64" => Ok(call_udf(ScalarUDF::from(Base64::new()), vec![value])),
                    "hex" => Ok(udf_fn::spark_hex(value)),
                    "utf-8" => Ok(call_udf(
                        ScalarUDF::from(Decode::new()),
                        vec![value, format],
                    )),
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
            let ansi_mode = function_context.plan_config.ansi_mode;
            Ok(call_udf(
                ScalarUDF::from(ToChar::new(ansi_mode)),
                vec![value, format],
            ))
        }
    }
}

pub(super) fn list_built_in_string_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::catalog::common::ScalarFunctionBuilder as F;

    vec![
        ("ascii", F::custom(ascii)),
        ("base64", F::udf(Base64::new())),
        ("bit_length", F::custom(bit_length)),
        ("btrim", F::custom(btrim)),
        ("char", F::unary(udf_fn::chr)),
        ("char_length", F::custom(length)),
        ("character_length", F::custom(length)),
        ("chr", F::unary(udf_fn::chr)),
        ("collate", F::unknown("collate")),
        ("collation", F::unknown("collation")),
        ("concat_ws", F::udf(ConcatWs::new())),
        ("contains", F::custom(contains)),
        ("decode", F::udf(Decode::new())),
        ("elt", F::udf(SparkElt::new())),
        ("encode", F::udf(Encode::new())),
        ("endswith", F::custom(endswith)),
        ("find_in_set", F::binary(udf_fn::find_in_set)),
        ("format_number", F::udf(FormatNumber::new())),
        ("format_string", F::udf(FormatStringFunc::new())),
        ("from_base32", F::udf(FromBase32::new())),
        ("initcap", F::unary(udf_fn::initcap)),
        (
            "instr",
            F::custom(|input| match input.arguments.len() {
                2 => {
                    let (string, substring) = input.arguments.two()?;
                    Ok(udf_fn::instr(string, substring))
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
        ("left", F::binary(udf_fn::left)),
        ("len", F::custom(length)),
        ("length", F::custom(length)),
        ("levenshtein", F::udf(Levenshtein::new())),
        ("locate", F::custom(position)),
        ("lower", F::custom(lower)),
        ("lpad", F::var_arg(udf_fn::lpad)),
        (
            "ltrim",
            F::custom(trim_function(|args| {
                call_udf(ScalarUDF::from(LtrimFunc::new()), args)
            })),
        ),
        ("luhn_check", F::unary(udf_fn::spark_luhn_check)),
        ("make_valid_utf8", F::udf(MakeValidUtf8::new())),
        ("mask", F::udf(Mask::new())),
        ("octet_length", F::custom(octet_length)),
        ("overlay", F::custom(overlay)),
        ("position", F::custom(position)),
        ("printf", F::udf(FormatStringFunc::new())),
        ("quote", F::udf(Quote::new())),
        ("randstr", F::udf(Randstr::new())),
        ("regexp_count", F::udf(RegexpCountFunc::new())),
        ("regexp_extract", F::udf(RegexpExtract::new())),
        ("regexp_extract_all", F::udf(RegexpExtractAll::new())),
        ("regexp_instr", F::custom(regexp_instr)),
        ("regexp_replace", F::custom(regexp_replace)),
        ("regexp_substr", F::custom(regexp_substr)),
        ("repeat", F::binary(udf_fn::repeat)),
        ("replace", F::custom(replace)),
        ("right", F::binary(udf_fn::right)),
        ("rpad", F::var_arg(udf_fn::rpad)),
        (
            "rtrim",
            F::custom(trim_function(|args| {
                call_udf(ScalarUDF::from(RtrimFunc::new()), args)
            })),
        ),
        ("sentences", F::udf(Sentences::new())),
        ("soundex", F::udf(Soundex::new())),
        ("space", F::unary(space)),
        ("split", F::udf(Split::new())),
        ("split_part", F::ternary(udf_fn::split_part)),
        ("startswith", F::custom(startswith)),
        ("substr", F::custom(substr)),
        ("substring", F::custom(substr)),
        ("substring_index", F::ternary(udf_fn::substr_index)),
        ("to_base32", F::udf(ToBase32::new())),
        ("to_binary", F::udf(ToBinary::new())),
        ("to_char", F::custom(to_char)),
        ("to_number", F::udf(ToNumber::new(false))),
        ("to_varchar", F::custom(to_char)),
        ("translate", F::ternary(udf_fn::translate)),
        (
            "trim",
            F::custom(trim_function(|args| {
                call_udf(ScalarUDF::from(BTrimFunc::new()), args)
            })),
        ),
        ("try_to_binary", F::udf(TryToBinary::new())),
        ("try_to_number", F::udf(ToNumber::new(true))),
        ("try_validate_utf8", F::custom(try_validate_utf8)),
        ("ucase", F::custom(upper)),
        ("unbase64", F::udf(Unbase64::new())),
        ("upper", F::custom(upper)),
        ("validate_utf8", F::custom(validate_utf8)),
        ("strpos", F::binary(udf_fn::strpos)),
    ]
}
