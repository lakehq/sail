// SPDX-License-Identifier: Apache-2.0

use arrow::datatypes::DataType;
use datafusion_common::ScalarValue;
use datafusion_expr::{Operator, ScalarUDF};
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
use sail_function::scalar::misc::uuid::Uuid;
use sail_function::scalar::misc::version::Version;
use sail_function::sketch::DEFAULT_THETA_LG_NOM_ENTRIES;

use crate::builtin::common::{ScalarFunction, ScalarFunctionInput};
use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::{BoundExpr, builtin, call_udf, cast, lit, not, try_cast, when};

fn assert_true(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let (err_msg, col) = if arguments.len() == 1 {
        let col = arguments.one()?;
        let col_name = function_context
            .argument_display_names
            .first()
            .cloned()
            .unwrap_or_default();
        (
            lit(ScalarValue::Utf8(Some(format!(
                "'{col_name}' is not true!"
            )))),
            col,
        )
    } else if arguments.len() == 2 {
        let (col, err_msg) = arguments.two()?;
        (err_msg, col)
    } else {
        return Err(PlanFunctionError::invalid(format!(
            "assert_true expects at most two arguments, got {}",
            arguments.len()
        )));
    };

    let col_dt = col.data_type()?;
    if !matches!(col_dt, DataType::Boolean | DataType::Null) {
        return Err(PlanFunctionError::invalid(format!(
            "assert_true expects a boolean condition, got {col_dt}"
        )));
    }

    when(
        not(col),
        call_udf(ScalarUDF::from(RaiseError::new()), vec![err_msg]),
    )
    .otherwise(lit(ScalarValue::Null))
}

fn current_catalog(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    input.arguments.zero()?;
    if let Some(default_catalog) = input.function_context.default_catalog {
        return Ok(lit(default_catalog.to_string()));
    }
    let Some(session) = input.function_context.session_context else {
        return Ok(lit("sail"));
    };
    let catalog_manager = session.extension::<CatalogManager>()?;
    Ok(lit(catalog_manager.default_catalog()?.to_string()))
}

fn current_database(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    input.arguments.zero()?;
    if let Some(default_database) = input.function_context.default_database {
        let namespace: sail_catalog::provider::Namespace = default_database
            .iter()
            .map(|part| std::sync::Arc::<str>::from(part.as_str()))
            .collect::<Vec<_>>()
            .try_into()
            .map_err(|_| PlanFunctionError::invalid("empty default database namespace"))?;
        return Ok(lit(quote_namespace_if_needed(&namespace)));
    }
    let Some(session) = input.function_context.session_context else {
        return Ok(lit("default"));
    };
    let catalog_manager = session.extension::<CatalogManager>()?;
    Ok(lit(quote_namespace_if_needed(
        &catalog_manager.default_database()?,
    )))
}

fn current_user(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    input.arguments.zero()?;
    Ok(lit(input
        .function_context
        .plan_config
        .session_user_id
        .clone()))
}

fn input_file_name() -> BoundExpr {
    call_udf(
        ScalarUDF::from(CoalesceFunc::new()),
        vec![
            call_udf(datafusion::functions::core::input_file_name(), vec![]),
            lit(""),
        ],
    )
}

fn input_file_block_start() -> BoundExpr {
    call_udf(ScalarUDF::from(InputFileBlockStartFunc::new()), vec![])
}

fn input_file_block_length() -> BoundExpr {
    call_udf(ScalarUDF::from(InputFileBlockLengthFunc::new()), vec![])
}

fn type_of(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let expr = arguments.one()?;
    let field = expr.field_ref()?;
    if let Some(raw) = field
        .metadata()
        .get(sail_common::metadata::SAIL_SPARK_INTERVAL_METADATA_KEY)
        && let Ok(meta) = sail_common::metadata::SparkIntervalMetadata::from_json(raw)
    {
        return Ok(lit(format_spark_interval_metadata(meta)));
    }
    let data_type = field.data_type().clone();
    if let Some(session) = function_context.session_context
        && let Ok(service) = session.extension::<PlanService>()
    {
        let formatted = service
            .plan_formatter()
            .data_type_to_simple_string(&data_type)?;
        return Ok(lit(formatted));
    }
    Ok(lit(format_arrow_type_simple(&data_type)))
}

fn format_spark_interval_metadata(meta: sail_common::metadata::SparkIntervalMetadata) -> String {
    use sail_common::metadata::{
        DayTimeIntervalField, SparkIntervalMetadata, YearMonthIntervalField,
    };
    let ym = |f: YearMonthIntervalField| match f {
        YearMonthIntervalField::Year => "year",
        YearMonthIntervalField::Month => "month",
    };
    let dt = |f: DayTimeIntervalField| match f {
        DayTimeIntervalField::Day => "day",
        DayTimeIntervalField::Hour => "hour",
        DayTimeIntervalField::Minute => "minute",
        DayTimeIntervalField::Second => "second",
    };
    match meta {
        SparkIntervalMetadata::YearMonth {
            start_field,
            end_field,
        } => {
            if start_field == end_field {
                format!("interval {}", ym(start_field))
            } else {
                format!("interval {} to {}", ym(start_field), ym(end_field))
            }
        }
        SparkIntervalMetadata::DayTime {
            start_field,
            end_field,
        } => {
            if start_field == end_field {
                format!("interval {}", dt(start_field))
            } else {
                format!("interval {} to {}", dt(start_field), dt(end_field))
            }
        }
    }
}

fn format_arrow_type_simple(dt: &DataType) -> String {
    match dt {
        DataType::Null => "void".to_string(),
        DataType::Boolean => "boolean".to_string(),
        DataType::Int8 => "tinyint".to_string(),
        DataType::Int16 => "smallint".to_string(),
        DataType::Int32 => "int".to_string(),
        DataType::Int64 => "bigint".to_string(),
        DataType::UInt8 => "unsigned tinyint".to_string(),
        DataType::UInt16 => "unsigned smallint".to_string(),
        DataType::UInt32 => "unsigned int".to_string(),
        DataType::UInt64 => "unsigned bigint".to_string(),
        DataType::Float16 => "half float".to_string(),
        DataType::Float32 => "float".to_string(),
        DataType::Float64 => "double".to_string(),
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => format!("decimal({p},{s})"),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string".to_string(),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => "binary".to_string(),
        DataType::Date32 | DataType::Date64 => "date".to_string(),
        DataType::Timestamp(_, Some(_)) => "timestamp".to_string(),
        DataType::Timestamp(_, None) => "timestamp_ntz".to_string(),
        DataType::Time32(arrow_schema::TimeUnit::Second) => "time(0)".to_string(),
        DataType::Time32(arrow_schema::TimeUnit::Millisecond) => "time(3)".to_string(),
        DataType::Time64(arrow_schema::TimeUnit::Microsecond) => "time(6)".to_string(),
        DataType::Time64(arrow_schema::TimeUnit::Nanosecond) => "time(9)".to_string(),
        DataType::Time32(_) | DataType::Time64(_) => "time".to_string(),
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            format!("array<{}>", format_arrow_type_simple(f.data_type()))
        }
        DataType::Struct(fields) => {
            let parts: Vec<String> = fields
                .iter()
                .map(|f| format!("{}:{}", f.name(), format_arrow_type_simple(f.data_type())))
                .collect();
            format!("struct<{}>", parts.join(","))
        }
        DataType::Map(entry, _) => {
            if let DataType::Struct(fields) = entry.data_type()
                && fields.len() == 2
            {
                return format!(
                    "map<{},{}>",
                    format_arrow_type_simple(fields[0].data_type()),
                    format_arrow_type_simple(fields[1].data_type())
                );
            }
            "map<string,string>".to_string()
        }
        DataType::Interval(arrow_schema::IntervalUnit::YearMonth) => {
            "interval year to month".to_string()
        }
        DataType::Duration(arrow_schema::TimeUnit::Microsecond) => {
            "interval day to second".to_string()
        }
        DataType::Interval(arrow_schema::IntervalUnit::MonthDayNano) => "interval".to_string(),
        other => format!("{other:?}").to_ascii_lowercase(),
    }
}

fn bitmap_bit_position(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let value = input.arguments.one()?;
    let num_bits = 8 * 4 * 1024;
    when(
        value.clone().gt(lit(0)),
        (value.clone() - lit(1)) % lit(num_bits),
    )
    .when(lit(true), (-value) % lit(num_bits))
    .end()
}

fn bitmap_bucket_number(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let value = input.arguments.one()?;
    let num_bits = 8 * 4 * 1024;
    when(
        value.clone().gt(lit(0)),
        lit(1) + (value.clone() - lit(1)) / lit(num_bits),
    )
    .when(lit(true), value / lit(num_bits))
    .end()
}

fn theta_union(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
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
            return Err(PlanFunctionError::invalid(format!(
                "theta_union requires 2 or 3 arguments, got {count}"
            )));
        }
    };
    Ok(call_udf(ScalarUDF::from(ThetaUnion::new()), arguments))
}

fn hll_union(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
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
            return Err(PlanFunctionError::invalid(format!(
                "hll_union requires 2 or 3 arguments, got {count}"
            )));
        }
    };
    Ok(call_udf(ScalarUDF::from(HllUnion::new()), arguments))
}

fn spark_cast_to_uuid(safe: bool) -> ScalarFunction {
    crate::builtin::common::ScalarFunctionBuilder::custom(move |input| {
        let mut metadata = std::collections::HashMap::new();
        metadata.insert(
            sail_common_datafusion::uuid::UUID_METADATA_KEY.to_string(),
            sail_common_datafusion::uuid::UUID_EXTENSION_NAME.to_string(),
        );
        let target = std::sync::Arc::new(
            arrow_schema::Field::new("uuid", arrow_schema::DataType::FixedSizeBinary(16), true)
                .with_metadata(metadata),
        );
        Ok(call_udf(
            ScalarUDF::from(sail_common_datafusion::uuid::UuidCast::new(target, safe)),
            input.arguments,
        ))
    })
}

fn spark_cast_to_interval(is_day_time: bool, is_try: bool) -> ScalarFunction {
    crate::builtin::common::ScalarFunctionBuilder::custom(move |input| {
        let (value_expression, qualifier_expr) = input.arguments.two()?;
        let qualifier_json = match qualifier_expr.as_literal() {
            Some(
                ScalarValue::Utf8(Some(s))
                | ScalarValue::LargeUtf8(Some(s))
                | ScalarValue::Utf8View(Some(s)),
            ) => s.clone(),
            _ => {
                return Err(PlanFunctionError::invalid(
                    "interval cast qualifier must be a string literal",
                ));
            }
        };
        let meta = sail_common::metadata::SparkIntervalMetadata::from_json(&qualifier_json)
            .map_err(|e| PlanFunctionError::invalid(format!("invalid interval qualifier: {e}")))?;
        let input_dt = value_expression.field_ref()?.data_type().clone();
        match input_dt {
            arrow_schema::DataType::Utf8
            | arrow_schema::DataType::LargeUtf8
            | arrow_schema::DataType::Utf8View => {
                if is_day_time {
                    Ok(call_udf(
                        ScalarUDF::from(
                            sail_function::scalar::datetime::interval::DayTimeInterval::new(
                                Some(meta),
                                is_try,
                            ),
                        ),
                        vec![value_expression],
                    ))
                } else {
                    Ok(call_udf(
                        ScalarUDF::from(
                            sail_function::scalar::datetime::interval::YearMonthInterval::new(
                                Some(meta),
                                is_try,
                            ),
                        ),
                        vec![value_expression],
                    ))
                }
            }
            _ => {
                let target_dt = if is_day_time {
                    arrow_schema::DataType::Duration(arrow_schema::TimeUnit::Microsecond)
                } else {
                    arrow_schema::DataType::Interval(arrow_schema::IntervalUnit::YearMonth)
                };
                let scaled = if is_day_time && input_dt.is_numeric() {
                    let multiplier: i64 = match meta {
                        sail_common::metadata::SparkIntervalMetadata::DayTime {
                            end_field, ..
                        } => match end_field {
                            sail_common::metadata::DayTimeIntervalField::Day => 86_400_000_000,
                            sail_common::metadata::DayTimeIntervalField::Hour => 3_600_000_000,
                            sail_common::metadata::DayTimeIntervalField::Minute => 60_000_000,
                            sail_common::metadata::DayTimeIntervalField::Second => 1_000_000,
                        },
                        _ => 1_000_000,
                    };
                    if input_dt.is_integer() {
                        let as_i64 = if matches!(input_dt, arrow_schema::DataType::Int64) {
                            value_expression
                        } else {
                            cast(value_expression, arrow_schema::DataType::Int64)
                        };
                        as_i64 * lit(multiplier)
                    } else {
                        let as_f64 = if matches!(input_dt, arrow_schema::DataType::Float64) {
                            value_expression
                        } else {
                            cast(value_expression, arrow_schema::DataType::Float64)
                        };
                        cast(
                            as_f64 * lit(multiplier as f64),
                            arrow_schema::DataType::Int64,
                        )
                    }
                } else if !is_day_time && input_dt.is_numeric() {
                    let multiplier: i32 = match meta {
                        sail_common::metadata::SparkIntervalMetadata::YearMonth {
                            end_field: sail_common::metadata::YearMonthIntervalField::Year,
                            ..
                        } => 12,
                        _ => 1,
                    };
                    let as_i32 = if matches!(input_dt, arrow_schema::DataType::Int32) {
                        value_expression
                    } else {
                        cast(value_expression, arrow_schema::DataType::Int32)
                    };
                    if multiplier == 1 {
                        as_i32
                    } else {
                        as_i32 * lit(multiplier)
                    }
                } else {
                    value_expression
                };
                let inner = if scaled.field_ref()?.data_type() == &target_dt {
                    scaled
                } else if is_try {
                    try_cast(scaled, target_dt)
                } else {
                    cast(scaled, target_dt)
                };
                let json = meta.to_json().map_err(|e| {
                    PlanFunctionError::invalid(format!("invalid interval qualifier: {e}"))
                })?;
                Ok(inner.with_metadata(std::collections::HashMap::from([(
                    sail_common::metadata::SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                    json,
                )])))
            }
        }
    })
}

fn spark_cast_to_udt(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let (value_expression, target_expr) = input.arguments.two()?;
    let target_json = match target_expr.as_literal() {
        Some(
            ScalarValue::Utf8(Some(s))
            | ScalarValue::LargeUtf8(Some(s))
            | ScalarValue::Utf8View(Some(s)),
        ) => s.clone(),
        _ => {
            return Err(PlanFunctionError::invalid(
                "UDT cast metadata must be a string literal",
            ));
        }
    };
    let target: sail_common::metadata::SparkUdtMetadata = serde_json::from_str(&target_json)
        .map_err(|e| PlanFunctionError::internal(format!("invalid UDT metadata: {e}")))?;
    let source_field = value_expression.field_ref()?;
    if let Some(source_meta) = source_field
        .metadata()
        .get(sail_common::metadata::SAIL_SPARK_UDT_METADATA_KEY)
    {
        let source: sail_common::metadata::SparkUdtMetadata = serde_json::from_str(source_meta)
            .map_err(|e| PlanFunctionError::internal(format!("invalid UDT metadata: {e}")))?;
        let same_type = match (&source.jvm_class, &target.jvm_class) {
            (Some(src), Some(dst)) => src == dst,
            (None, None) => {
                source.python_class.is_some() && source.python_class == target.python_class
            }
            _ => false,
        };
        if same_type {
            return Ok(
                value_expression.with_metadata(std::collections::HashMap::from([(
                    sail_common::metadata::SAIL_SPARK_UDT_METADATA_KEY.to_string(),
                    source_meta.clone(),
                )])),
            );
        }
        if source.jvm_class.is_none() || target.jvm_class.is_none() {
            return Err(PlanFunctionError::analysis(
                "cannot cast between incompatible user-defined types",
            ));
        }
    }
    Err(PlanFunctionError::unsupported(
        "user defined data type should only exist in a field",
    ))
}

pub(super) fn list_built_in_misc_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::builtin::common::ScalarFunctionBuilder as F;

    vec![
        ("aes_decrypt", F::udf(AESDecrypt::new())),
        ("aes_encrypt", F::udf(AESEncrypt::new())),
        ("assert_true", F::custom(assert_true)),
        ("bitmap_bit_position", F::custom(bitmap_bit_position)),
        ("bitmap_bucket_number", F::custom(bitmap_bucket_number)),
        ("bitmap_count", F::unary(builtin::spark_bitmap_count)),
        ("current_catalog", F::custom(current_catalog)),
        ("current_database", F::custom(current_database)),
        ("current_path", F::unknown("current_path")),
        ("current_schema", F::custom(current_database)),
        ("current_user", F::custom(current_user)),
        ("from_avro", F::unknown("from_avro")),
        ("from_protobuf", F::unknown("from_protobuf")),
        ("equal_null", F::binary_op(Operator::IsNotDistinctFrom)),
        ("hmac", F::udf(Hmac::new())),
        ("spark_cast_to_uuid", spark_cast_to_uuid(false)),
        ("spark_try_cast_to_uuid", spark_cast_to_uuid(true)),
        (
            "spark_cast_to_year_month_interval",
            spark_cast_to_interval(false, false),
        ),
        (
            "spark_try_cast_to_year_month_interval",
            spark_cast_to_interval(false, true),
        ),
        ("spark_cast_to_udt", F::custom(spark_cast_to_udt)),
        (
            "spark_cast_to_day_time_interval",
            spark_cast_to_interval(true, false),
        ),
        (
            "spark_try_cast_to_day_time_interval",
            spark_cast_to_interval(true, true),
        ),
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
