// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, IntervalUnit, Schema, TimeUnit};
use datafusion::arrow::compute::CastOptions;
use datafusion_common::ScalarValue;
use datafusion_expr::{Operator, ScalarUDF};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{BinaryExpr, CastExpr, Literal, TryCastExpr};
use sail_common::metadata::{
    SAIL_SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata, YearMonthIntervalField,
};
use sail_common_datafusion::utils::datetime::{arrow_timezone_label, resolve_spark_timezone};
use sail_common_datafusion::uuid::{UuidCast, contains_uuid};
use sail_common_datafusion::variant::{is_marked_variant_storage_type, is_variant_storage_field};
use sail_function::scalar::conversion::cast_string_to_int32::{
    CastStringToInt32, parse_spark_legacy_string_to_i64,
};
use sail_function::scalar::conversion::float_to_decimal::FloatToDecimal;
use sail_function::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use sail_function::scalar::datetime::convert_tz::ConvertTz;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::interval::{
    CalendarInterval, DayTimeInterval, YearMonthInterval, YearMonthIntervalMonths,
};
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::r#struct::struct_rename::StructRename;
use sail_function::scalar::variant::cast_to_variant::CastToVariant;
use sail_function::scalar::variant::variant_get::VariantGet;

use crate::error::PlanBackendResult;
use crate::kernel::expression::physical::wrap_scalar_udf_call;

/// Builds a Spark-compatible physical cast, handling Variant extraction, UUID conversions,
/// temporal/string/decimal conversions, and positional struct field renaming.
pub fn build_physical_cast(
    child: Arc<dyn PhysicalExpr>,
    target_field: &Field,
    is_try: bool,
    ansi_mode: bool,
    session_timezone: &str,
    schema: &Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    build_physical_cast_with_interval_meta(
        child,
        target_field,
        is_try,
        ansi_mode,
        session_timezone,
        schema,
        None,
    )
}

/// Builds a Spark-compatible physical cast matching nested struct fields by name (filling missing
/// target fields with NULL and preserving Map/List/Struct containers).
pub fn build_physical_cast_by_name(
    child: Arc<dyn PhysicalExpr>,
    target_type: DataType,
    case_sensitive: bool,
    is_try: bool,
    ansi_mode: bool,
    session_timezone: &str,
) -> Arc<dyn PhysicalExpr> {
    Arc::new(SparkNestedCastExpr {
        child,
        target_type,
        by_name: true,
        case_sensitive,
        is_try,
        ansi_mode,
        session_timezone: session_timezone.to_string(),
    })
}

pub(crate) fn build_physical_cast_with_interval_meta(
    child: Arc<dyn PhysicalExpr>,
    target_field: &Field,
    is_try: bool,
    ansi_mode: bool,
    session_timezone: &str,
    schema: &Schema,
    source_interval_meta: Option<String>,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    build_physical_cast_with_options(
        child,
        target_field,
        is_try,
        ansi_mode,
        session_timezone,
        schema,
        source_interval_meta,
        false,
        false,
    )
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn build_physical_cast_with_options(
    child: Arc<dyn PhysicalExpr>,
    target_field: &Field,
    is_try: bool,
    ansi_mode: bool,
    session_timezone: &str,
    schema: &Schema,
    source_interval_meta: Option<String>,
    by_name: bool,
    case_sensitive: bool,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let target_type = target_field.data_type().clone();
    if let Ok(source_field) = child.return_field(schema) {
        let source_is_variant = is_variant_storage_field(source_field.as_ref());
        let target_is_variant = is_variant_storage_field(target_field);
        if source_is_variant && target_is_variant {
            return Ok(child);
        }
        if target_is_variant {
            let udf = ScalarUDF::new_from_impl(CastToVariant::new());
            return wrap_scalar_udf_call(udf, vec![child], schema);
        }
        if source_is_variant {
            let tz: Arc<str> = Arc::from(resolve_spark_timezone(session_timezone).as_ref());
            return wrap_variant_cast(child, &target_type, is_try, tz, schema);
        }
        let target_ref = Arc::new(target_field.clone());
        if contains_uuid(source_field.as_ref()) || contains_uuid(target_ref.as_ref()) {
            let source_type = source_field.data_type().clone();
            let unique_target = unique_struct_field_names(&target_type);
            let renamed_type = build_positional_struct_rename_type(&source_type, &unique_target);
            let prepare_for_cast = unique_target != target_type && renamed_type != unique_target;
            let mut expr = if renamed_type != source_type || prepare_for_cast {
                wrap_struct_rename_with_prepare(child, renamed_type, prepare_for_cast, schema)?
            } else {
                child
            };
            let unique_target_field =
                Arc::new(target_field.clone().with_data_type(unique_target.clone()));
            let uuid_safe = is_try || !ansi_mode;
            expr = wrap_uuid_cast(expr, Arc::clone(&unique_target_field), uuid_safe, schema)?;
            if expr.data_type(schema).ok().as_ref() != Some(&unique_target) {
                expr = cast_struct_positionally_physical(
                    expr,
                    &unique_target,
                    is_try,
                    ansi_mode,
                    schema,
                )?;
                expr = wrap_uuid_cast(expr, unique_target_field, uuid_safe, schema)?;
            }
            if unique_target != target_type {
                expr = wrap_struct_rename(expr, target_type, schema)?;
                expr = wrap_uuid_cast(expr, target_ref, uuid_safe, schema)?;
            }
            return Ok(expr);
        }

        let source_type = source_field.data_type().clone();
        let tz_arc: Arc<str> = Arc::from(session_timezone);
        let arrow_tz_label: Arc<str> = Arc::from(arrow_timezone_label(session_timezone).as_ref());
        let override_string_cast = matches!(
            source_type,
            DataType::Float32
                | DataType::Float64
                | DataType::Date32
                | DataType::Date64
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Duration(_)
                | DataType::Interval(_)
                | DataType::Timestamp(_, _)
                | DataType::List(_)
                | DataType::LargeList(_)
                | DataType::FixedSizeList(_, _)
                | DataType::ListView(_)
                | DataType::LargeListView(_)
                | DataType::Struct(_)
                | DataType::Map(_, _)
        );

        match (&source_type, &target_type) {
            (DataType::Date32 | DataType::Date64, DataType::Timestamp(unit, Some(target_tz))) => {
                return cast_timestamp_ntz_to_ltz_physical(
                    child,
                    session_timezone,
                    *unit,
                    target_tz,
                    is_try,
                    schema,
                );
            }
            (DataType::Timestamp(_, None), DataType::Timestamp(unit, Some(target_tz))) => {
                return cast_timestamp_ntz_to_ltz_physical(
                    child,
                    session_timezone,
                    *unit,
                    target_tz,
                    is_try,
                    schema,
                );
            }
            (DataType::Timestamp(_, Some(_)), DataType::Timestamp(unit, None)) => {
                return cast_timestamp_ltz_to_ntz_physical(
                    child,
                    session_timezone,
                    *unit,
                    is_try,
                    schema,
                );
            }
            (DataType::Timestamp(unit, Some(src_tz)), DataType::Date32) => {
                if let Some(offset) = subminute_offset_seconds(session_timezone) {
                    let udf = ScalarUDF::from(Date::new(is_try));
                    let offset_lit: Arc<dyn PhysicalExpr> =
                        Arc::new(Literal::new(ScalarValue::Int32(Some(offset))));
                    return wrap_scalar_udf_call(udf, vec![child, offset_lit], schema);
                }
                let is_utc = matches!(
                    arrow_tz_label.as_ref(),
                    "UTC" | "Etc/UTC" | "Z" | "+00:00" | "-00:00"
                );
                let relabeled: Arc<dyn PhysicalExpr> =
                    if is_utc && matches!(unit, TimeUnit::Microsecond | TimeUnit::Nanosecond) {
                        // For UTC, naive Timestamp(*unit, None) has identical epoch ticks and avoids
                        // chrono date-range overflow for extreme i64 microsecond/nanosecond values.
                        Arc::new(CastExpr::new(child, DataType::Timestamp(*unit, None), None))
                    } else if src_tz.as_ref() != arrow_tz_label.as_ref() {
                        Arc::new(CastExpr::new(
                            child,
                            DataType::Timestamp(*unit, Some(Arc::clone(&arrow_tz_label))),
                            None,
                        ))
                    } else {
                        child
                    };
                return if is_try || !ansi_mode {
                    Ok(Arc::new(TryCastExpr::new(relabeled, DataType::Date32)))
                } else {
                    let options = CastOptions {
                        safe: false,
                        ..CastOptions::default()
                    };
                    Ok(Arc::new(CastExpr::new(
                        relabeled,
                        DataType::Date32,
                        Some(options),
                    )))
                };
            }
            (from, DataType::Timestamp(time_unit, _) | DataType::Duration(time_unit))
                if from.is_numeric() =>
            {
                let multiplier = match time_unit {
                    TimeUnit::Second => 1_i64,
                    TimeUnit::Millisecond => 1_000_i64,
                    TimeUnit::Microsecond => 1_000_000_i64,
                    TimeUnit::Nanosecond => 1_000_000_000_i64,
                };
                let scaled: Arc<dyn PhysicalExpr> = if from.is_integer() {
                    let as_i64: Arc<dyn PhysicalExpr> = if matches!(from, DataType::Int64) {
                        child
                    } else {
                        Arc::new(CastExpr::new(child, DataType::Int64, None))
                    };
                    if multiplier == 1 {
                        as_i64
                    } else {
                        Arc::new(BinaryExpr::new(
                            as_i64,
                            Operator::Multiply,
                            Arc::new(Literal::new(ScalarValue::Int64(Some(multiplier)))),
                        ))
                    }
                } else {
                    let as_f64: Arc<dyn PhysicalExpr> = if matches!(from, DataType::Float64) {
                        child
                    } else {
                        Arc::new(CastExpr::new(child, DataType::Float64, None))
                    };
                    let prod: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                        as_f64,
                        Operator::Multiply,
                        Arc::new(Literal::new(ScalarValue::Float64(Some(multiplier as f64)))),
                    ));
                    Arc::new(CastExpr::new(prod, DataType::Int64, None))
                };
                return if is_try || !ansi_mode {
                    Ok(Arc::new(TryCastExpr::new(scaled, target_type)))
                } else {
                    let options = CastOptions {
                        safe: false,
                        ..CastOptions::default()
                    };
                    Ok(Arc::new(CastExpr::new(scaled, target_type, Some(options))))
                };
            }
            (DataType::Timestamp(time_unit, _) | DataType::Duration(time_unit), to)
                if to.is_numeric() =>
            {
                let multiplier = match time_unit {
                    TimeUnit::Second => 1_i64,
                    TimeUnit::Millisecond => 1_000_i64,
                    TimeUnit::Microsecond => 1_000_000_i64,
                    TimeUnit::Nanosecond => 1_000_000_000_i64,
                };
                let raw_i64: Arc<dyn PhysicalExpr> =
                    Arc::new(CastExpr::new(child, DataType::Int64, None));
                let seconds: Arc<dyn PhysicalExpr> = if to.is_integer() {
                    if multiplier == 1 {
                        raw_i64
                    } else {
                        Arc::new(BinaryExpr::new(
                            raw_i64,
                            Operator::Divide,
                            Arc::new(Literal::new(ScalarValue::Int64(Some(multiplier)))),
                        ))
                    }
                } else {
                    let raw_f64: Arc<dyn PhysicalExpr> =
                        Arc::new(CastExpr::new(raw_i64, DataType::Float64, None));
                    Arc::new(BinaryExpr::new(
                        raw_f64,
                        Operator::Divide,
                        Arc::new(Literal::new(ScalarValue::Float64(Some(multiplier as f64)))),
                    ))
                };
                if seconds.data_type(schema).ok().as_ref() == Some(&target_type) {
                    return Ok(seconds);
                }
                return if is_try || !ansi_mode {
                    Ok(Arc::new(TryCastExpr::new(seconds, target_type)))
                } else {
                    let options = CastOptions {
                        safe: false,
                        ..CastOptions::default()
                    };
                    Ok(Arc::new(CastExpr::new(seconds, target_type, Some(options))))
                };
            }
            (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, DataType::Date32) => {
                let udf = ScalarUDF::from(Date::new(is_try || !ansi_mode));
                return wrap_scalar_udf_call(udf, vec![child], schema);
            }
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Timestamp(TimeUnit::Microsecond, tz),
            ) => {
                let udf = ScalarUDF::from(Timestamp::try_new(
                    tz.as_ref().map(|_| Arc::clone(&tz_arc)),
                    ansi_mode,
                    is_try,
                )?);
                let parsed = wrap_scalar_udf_call(udf, vec![child], schema)?;
                if parsed.data_type(schema).ok().as_ref() != Some(&target_type) {
                    return Ok(Arc::new(CastExpr::new(parsed, target_type, None)));
                }
                return Ok(parsed);
            }
            (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, DataType::Int32)
                if !ansi_mode && !is_try =>
            {
                let udf = ScalarUDF::from(CastStringToInt32::new());
                return wrap_scalar_udf_call(udf, vec![child], schema);
            }
            (DataType::Interval(IntervalUnit::YearMonth), to) if to.is_integer() => {
                let udf = ScalarUDF::from(YearMonthIntervalMonths::new());
                let months = wrap_scalar_udf_call(udf, vec![child], schema)?;
                let is_year_end = source_interval_meta
                    .as_deref()
                    .and_then(|v| SparkIntervalMetadata::from_json(v).ok())
                    .is_some_and(|meta| {
                        matches!(
                            meta,
                            SparkIntervalMetadata::YearMonth {
                                end_field: YearMonthIntervalField::Year,
                                ..
                            }
                        )
                    });
                let value: Arc<dyn PhysicalExpr> = if is_year_end {
                    Arc::new(BinaryExpr::new(
                        months,
                        Operator::Divide,
                        Arc::new(Literal::new(ScalarValue::Int32(Some(12)))),
                    ))
                } else {
                    months
                };
                return if is_try || !ansi_mode {
                    Ok(Arc::new(TryCastExpr::new(value, target_type)))
                } else {
                    let options = CastOptions {
                        safe: false,
                        ..CastOptions::default()
                    };
                    Ok(Arc::new(CastExpr::new(value, target_type, Some(options))))
                };
            }
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
            ) if !is_try && !ansi_mode => {
                if let Some(lit) = child.downcast_ref::<Literal>()
                    && let Some(raw_opt) = lit.value().try_as_str()
                {
                    let parsed = raw_opt.and_then(parse_spark_legacy_string_to_i64);
                    let scalar = match target_type {
                        DataType::Int8 => {
                            ScalarValue::Int8(parsed.and_then(|v| i8::try_from(v).ok()))
                        }
                        DataType::Int16 => {
                            ScalarValue::Int16(parsed.and_then(|v| i16::try_from(v).ok()))
                        }
                        DataType::Int32 => {
                            ScalarValue::Int32(parsed.and_then(|v| i32::try_from(v).ok()))
                        }
                        DataType::Int64 => ScalarValue::Int64(parsed),
                        _ => unreachable!(),
                    };
                    return Ok(Arc::new(Literal::new(scalar)));
                }
                if matches!(target_type, DataType::Int32) {
                    let udf = ScalarUDF::from(CastStringToInt32::new());
                    return wrap_scalar_udf_call(udf, vec![child], schema);
                }
            }
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Interval(IntervalUnit::YearMonth),
            ) => {
                let target_meta = target_field
                    .metadata()
                    .get(SAIL_SPARK_INTERVAL_METADATA_KEY)
                    .and_then(|v| SparkIntervalMetadata::from_json(v).ok());
                let udf = ScalarUDF::from(YearMonthInterval::new(target_meta, is_try));
                return wrap_scalar_udf_call(udf, vec![child], schema);
            }
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Duration(TimeUnit::Microsecond),
            ) => {
                let target_meta = target_field
                    .metadata()
                    .get(SAIL_SPARK_INTERVAL_METADATA_KEY)
                    .and_then(|v| SparkIntervalMetadata::from_json(v).ok());
                let udf = ScalarUDF::from(DayTimeInterval::new(target_meta, is_try));
                return wrap_scalar_udf_call(udf, vec![child], schema);
            }
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Interval(IntervalUnit::MonthDayNano),
            ) => {
                let udf = ScalarUDF::from(CalendarInterval::default());
                return wrap_scalar_udf_call(udf, vec![child], schema);
            }
            (DataType::Float32 | DataType::Float64, DataType::Decimal128(precision, scale)) => {
                let udf = ScalarUDF::from(FloatToDecimal::new(
                    *precision,
                    *scale,
                    is_try || !ansi_mode,
                ));
                return wrap_scalar_udf_call(udf, vec![child], schema);
            }
            (_, DataType::Utf8) if override_string_cast => {
                let udf = ScalarUDF::from(ToUtf8::new().with_timezone(Some(tz_arc)));
                let mut args = vec![child];
                if let Some(meta) = source_interval_meta {
                    args.push(Arc::new(Literal::new(ScalarValue::Utf8(Some(meta)))));
                }
                return wrap_scalar_udf_call(udf, args, schema);
            }
            (_, DataType::LargeUtf8) if override_string_cast => {
                let udf = ScalarUDF::from(ToLargeUtf8::new().with_timezone(Some(tz_arc)));
                let mut args = vec![child];
                if let Some(meta) = source_interval_meta {
                    args.push(Arc::new(Literal::new(ScalarValue::Utf8(Some(meta)))));
                }
                return wrap_scalar_udf_call(udf, args, schema);
            }
            (_, DataType::Utf8View) if override_string_cast => {
                let udf = ScalarUDF::from(ToUtf8View::new().with_timezone(Some(tz_arc)));
                let mut args = vec![child];
                if let Some(meta) = source_interval_meta {
                    args.push(Arc::new(Literal::new(ScalarValue::Utf8(Some(meta)))));
                }
                return wrap_scalar_udf_call(udf, args, schema);
            }
            _ => {}
        }

        if needs_spark_nested_cast(&source_type, &target_type, by_name) {
            return Ok(Arc::new(SparkNestedCastExpr {
                child,
                target_type,
                by_name,
                case_sensitive,
                is_try,
                ansi_mode,
                session_timezone: session_timezone.to_string(),
            }));
        }

        return cast_struct_positionally_physical(child, &target_type, is_try, ansi_mode, schema);
    }
    if is_try || !ansi_mode {
        Ok(Arc::new(TryCastExpr::new(child, target_type)))
    } else {
        Ok(Arc::new(CastExpr::new(child, target_type, None)))
    }
}

pub(crate) fn build_positional_struct_rename_type(from: &DataType, to: &DataType) -> DataType {
    if is_marked_variant_storage_type(from) && is_marked_variant_storage_type(to) {
        return from.clone();
    }
    match (from, to) {
        (DataType::Struct(src_fields), DataType::Struct(tgt_fields))
            if src_fields.len() == tgt_fields.len() =>
        {
            let fields: Fields = src_fields
                .iter()
                .zip(tgt_fields.iter())
                .map(|(src, tgt)| {
                    Arc::new(
                        Field::new(
                            tgt.name(),
                            build_positional_struct_rename_type(src.data_type(), tgt.data_type()),
                            src.is_nullable(),
                        )
                        .with_metadata(src.metadata().clone()),
                    )
                })
                .collect();
            DataType::Struct(fields)
        }
        (DataType::List(src), DataType::List(tgt)) => DataType::List(Arc::new(
            Field::new(
                tgt.name(),
                build_positional_struct_rename_type(src.data_type(), tgt.data_type()),
                src.is_nullable(),
            )
            .with_metadata(src.metadata().clone()),
        )),
        (DataType::LargeList(src), DataType::LargeList(tgt)) => DataType::LargeList(Arc::new(
            Field::new(
                tgt.name(),
                build_positional_struct_rename_type(src.data_type(), tgt.data_type()),
                src.is_nullable(),
            )
            .with_metadata(src.metadata().clone()),
        )),
        (DataType::FixedSizeList(src, sa), DataType::FixedSizeList(tgt, _)) => {
            DataType::FixedSizeList(
                Arc::new(
                    Field::new(
                        tgt.name(),
                        build_positional_struct_rename_type(src.data_type(), tgt.data_type()),
                        src.is_nullable(),
                    )
                    .with_metadata(src.metadata().clone()),
                ),
                *sa,
            )
        }
        (DataType::Map(src, sorted), DataType::Map(tgt, _)) => DataType::Map(
            Arc::new(
                Field::new(
                    tgt.name(),
                    build_positional_struct_rename_type(src.data_type(), tgt.data_type()),
                    src.is_nullable(),
                )
                .with_metadata(src.metadata().clone()),
            ),
            *sorted,
        ),
        _ => from.clone(),
    }
}

pub(crate) fn wrap_struct_rename(
    child: Arc<dyn PhysicalExpr>,
    target_type: DataType,
    schema: &Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    wrap_struct_rename_with_prepare(child, target_type, false, schema)
}

pub(crate) fn is_fixed_zero_offset_tz(timezone: &str) -> bool {
    matches!(
        timezone,
        "UTC"
            | "GMT"
            | "Z"
            | "+00:00"
            | "-00:00"
            | "+00:00:00"
            | "-00:00:00"
            | "Etc/UTC"
            | "Etc/GMT"
            | "Etc/GMT+0"
            | "Etc/GMT-0"
            | "Etc/GMT0"
            | "Etc/Universal"
            | "Etc/Zulu"
            | "Etc/UCT"
            | "UCT"
            | "Universal"
            | "Zulu"
            | "GMT+0"
            | "GMT-0"
            | "GMT0"
            | "UTC+0"
            | "UTC-0"
            | "UTC0"
    )
}

pub(crate) fn subminute_offset_seconds(session_timezone: &str) -> Option<i32> {
    let label = arrow_timezone_label(session_timezone);
    if label.as_ref() == "UTC" && !is_fixed_zero_offset_tz(session_timezone) {
        match sail_common_datafusion::utils::datetime::SparkZone::parse(session_timezone).ok()? {
            sail_common_datafusion::utils::datetime::SparkZone::Fixed(offset) => {
                Some(offset.local_minus_utc())
            }
            sail_common_datafusion::utils::datetime::SparkZone::Named(_) => None,
        }
    } else {
        None
    }
}

fn cast_timestamp_ntz_to_ltz_physical(
    child: Arc<dyn PhysicalExpr>,
    session_timezone: &str,
    target_unit: TimeUnit,
    target_tz: &Arc<str>,
    is_try: bool,
    schema: &Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let ntz_micros: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
        child,
        DataType::Timestamp(TimeUnit::Microsecond, None),
        None,
    ));
    let label: Arc<str> = Arc::from(arrow_timezone_label(session_timezone).as_ref());
    let instant: Arc<dyn PhysicalExpr> = if is_fixed_zero_offset_tz(session_timezone) {
        let micros: Arc<dyn PhysicalExpr> =
            Arc::new(CastExpr::new(ntz_micros, DataType::Int64, None));
        Arc::new(CastExpr::new(
            micros,
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(target_tz))),
            None,
        ))
    } else {
        let udf = ScalarUDF::from(ConvertTz::cast(is_try).with_output_timezone(Some(label)));
        let tz_lit: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Utf8(Some(
            session_timezone.to_string(),
        ))));
        let utc_lit: Arc<dyn PhysicalExpr> =
            Arc::new(Literal::new(ScalarValue::Utf8(Some("UTC".to_string()))));
        wrap_scalar_udf_call(udf, vec![tz_lit, utc_lit, ntz_micros], schema)?
    };
    let target_dt = DataType::Timestamp(target_unit, Some(Arc::clone(target_tz)));
    if instant.data_type(schema).ok().as_ref() != Some(&target_dt) {
        Ok(Arc::new(CastExpr::new(instant, target_dt, None)))
    } else {
        Ok(instant)
    }
}

fn cast_timestamp_ltz_to_ntz_physical(
    child: Arc<dyn PhysicalExpr>,
    session_timezone: &str,
    target_unit: TimeUnit,
    is_try: bool,
    schema: &Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let utc: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
        child,
        DataType::Timestamp(TimeUnit::Microsecond, None),
        None,
    ));
    let local: Arc<dyn PhysicalExpr> = if is_fixed_zero_offset_tz(session_timezone) {
        utc
    } else {
        let udf = ScalarUDF::from(ConvertTz::cast(is_try));
        let utc_lit: Arc<dyn PhysicalExpr> =
            Arc::new(Literal::new(ScalarValue::Utf8(Some("UTC".to_string()))));
        let tz_lit: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Utf8(Some(
            session_timezone.to_string(),
        ))));
        wrap_scalar_udf_call(udf, vec![utc_lit, tz_lit, utc], schema)?
    };
    let target_dt = DataType::Timestamp(target_unit, None);
    if local.data_type(schema).ok().as_ref() != Some(&target_dt) {
        Ok(Arc::new(CastExpr::new(local, target_dt, None)))
    } else {
        Ok(local)
    }
}

fn cast_struct_positionally_physical(
    child: Arc<dyn PhysicalExpr>,
    to: &DataType,
    is_try: bool,
    ansi_mode: bool,
    schema: &Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let from = child.data_type(schema)?;
    let target = unique_struct_field_names(to);
    let renamed_type = build_positional_struct_rename_type(&from, &target);
    let prepare_for_cast = &target != to && renamed_type != target;
    let renamed = if renamed_type != from || prepare_for_cast {
        wrap_struct_rename_with_prepare(child, renamed_type.clone(), prepare_for_cast, schema)?
    } else {
        child
    };
    let converted: Arc<dyn PhysicalExpr> = if renamed_type == target {
        renamed
    } else if is_try || (!ansi_mode && !is_infallible_widening_arrow_cast(&renamed_type, &target)) {
        Arc::new(TryCastExpr::new(renamed, target.clone()))
    } else {
        Arc::new(CastExpr::new(renamed, target.clone(), None))
    };
    if &target != to {
        wrap_struct_rename(converted, to.clone(), schema)
    } else {
        Ok(converted)
    }
}

fn is_infallible_widening_arrow_cast(from: &DataType, to: &DataType) -> bool {
    if from == to {
        return true;
    }
    matches!(
        (from, to),
        (
            DataType::Int8,
            DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64,
        ) | (
            DataType::Int16,
            DataType::Int32 | DataType::Int64 | DataType::Float32 | DataType::Float64,
        ) | (
            DataType::Int32,
            DataType::Int64 | DataType::Float32 | DataType::Float64,
        ) | (DataType::Int64, DataType::Float32 | DataType::Float64)
            | (DataType::Float32, DataType::Float64)
            | (
                DataType::Decimal128(_, _) | DataType::Decimal256(_, _),
                DataType::Float64,
            )
            | (
                DataType::Boolean
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Float32
                    | DataType::Float64,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            )
    )
}

fn unique_struct_field_names(data_type: &DataType) -> DataType {
    let nested = |field: &Arc<Field>| {
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(unique_struct_field_names(field.data_type())),
        )
    };
    match data_type {
        DataType::Struct(fields) => {
            let mut names = HashSet::new();
            let duplicate = fields.iter().any(|field| !names.insert(field.name()));
            DataType::Struct(
                fields
                    .iter()
                    .enumerate()
                    .map(|(index, field)| {
                        let field = nested(field);
                        if duplicate {
                            Arc::new(
                                field
                                    .as_ref()
                                    .clone()
                                    .with_name(format!("__sail_cast_{index}")),
                            )
                        } else {
                            field
                        }
                    })
                    .collect(),
            )
        }
        DataType::List(field) => DataType::List(nested(field)),
        DataType::LargeList(field) => DataType::LargeList(nested(field)),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(nested(field), *size),
        DataType::Map(field, sorted) => DataType::Map(nested(field), *sorted),
        _ => data_type.clone(),
    }
}

fn wrap_struct_rename_with_prepare(
    child: Arc<dyn PhysicalExpr>,
    target_type: DataType,
    prepare_for_cast: bool,
    schema: &Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let udf = ScalarUDF::from(StructRename::new(target_type));
    let args = if prepare_for_cast {
        vec![
            child,
            Arc::new(Literal::new(ScalarValue::Boolean(Some(true)))),
        ]
    } else {
        vec![child]
    };
    wrap_scalar_udf_call(udf, args, schema)
}

fn wrap_uuid_cast(
    child: Arc<dyn PhysicalExpr>,
    target: Arc<Field>,
    safe: bool,
    schema: &Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let udf = ScalarUDF::from(UuidCast::new(target, safe));
    wrap_scalar_udf_call(udf, vec![child], schema)
}

fn wrap_variant_cast(
    child: Arc<dyn PhysicalExpr>,
    target_type: &DataType,
    safe: bool,
    timezone: Arc<str>,
    schema: &Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let target_str = arrow_type_to_spark_simple_string(target_type);
    let udf = ScalarUDF::from(VariantGet::new(safe, timezone));
    let path_lit: Arc<dyn PhysicalExpr> =
        Arc::new(Literal::new(ScalarValue::Utf8(Some("$".to_string()))));
    let type_lit: Arc<dyn PhysicalExpr> =
        Arc::new(Literal::new(ScalarValue::Utf8(Some(target_str))));
    wrap_scalar_udf_call(udf, vec![child, path_lit, type_lit], schema)
}

fn arrow_type_to_spark_simple_string(dt: &DataType) -> String {
    match dt {
        DataType::Null => "void".to_string(),
        DataType::Boolean => "boolean".to_string(),
        DataType::Int8 => "tinyint".to_string(),
        DataType::Int16 => "smallint".to_string(),
        DataType::Int32 => "int".to_string(),
        DataType::Int64 => "bigint".to_string(),
        DataType::Float16 | DataType::Float32 => "float".to_string(),
        DataType::Float64 => "double".to_string(),
        DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => format!("decimal({p},{s})"),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string".to_string(),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => "binary".to_string(),
        DataType::Date32 | DataType::Date64 => "date".to_string(),
        DataType::Timestamp(_, Some(_)) => "timestamp".to_string(),
        DataType::Timestamp(_, None) => "timestamp_ntz".to_string(),
        DataType::Time32(_) | DataType::Time64(_) => "time".to_string(),
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            format!(
                "array<{}>",
                arrow_type_to_spark_simple_string(f.data_type())
            )
        }
        DataType::Struct(fields) => {
            let parts: Vec<String> = fields
                .iter()
                .map(|f| {
                    format!(
                        "{}:{}",
                        f.name(),
                        arrow_type_to_spark_simple_string(f.data_type())
                    )
                })
                .collect();
            format!("struct<{}>", parts.join(","))
        }
        DataType::Map(entries, _) => {
            if let DataType::Struct(kv) = entries.data_type()
                && kv.len() == 2
            {
                format!(
                    "map<{},{}>",
                    arrow_type_to_spark_simple_string(kv[0].data_type()),
                    arrow_type_to_spark_simple_string(kv[1].data_type())
                )
            } else {
                "map<string,string>".to_string()
            }
        }
        _ => "string".to_string(),
    }
}

fn leaf_needs_spark_cast(from: &DataType, to: &DataType) -> bool {
    if from == to {
        return false;
    }
    matches!(
        (from, to),
        (
            DataType::Float32
                | DataType::Float64
                | DataType::Date32
                | DataType::Date64
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Duration(_)
                | DataType::Interval(_)
                | DataType::Timestamp(_, _)
                | DataType::List(_)
                | DataType::LargeList(_)
                | DataType::FixedSizeList(_, _)
                | DataType::ListView(_)
                | DataType::LargeListView(_)
                | DataType::Struct(_)
                | DataType::Map(_, _),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) | (
            DataType::Date32 | DataType::Date64,
            DataType::Timestamp(_, Some(_)),
        ) | (
            DataType::Timestamp(_, None),
            DataType::Timestamp(_, Some(_)),
        ) | (
            DataType::Timestamp(_, Some(_)),
            DataType::Timestamp(_, None),
        ) | (DataType::Timestamp(_, Some(_)), DataType::Date32)
            | (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Date32 | DataType::Timestamp(TimeUnit::Microsecond, _),
            )
    )
}

fn needs_spark_nested_cast(from: &DataType, to: &DataType, by_name: bool) -> bool {
    match (from, to) {
        (DataType::Struct(sf), DataType::Struct(tf)) => {
            if by_name || sf.len() != tf.len() {
                return true;
            }
            sf.iter().zip(tf.iter()).any(|(s, t)| {
                leaf_needs_spark_cast(s.data_type(), t.data_type())
                    || needs_spark_nested_cast(s.data_type(), t.data_type(), by_name)
            })
        }
        (DataType::FixedSizeList(_, 0), DataType::FixedSizeList(_, 0)) => true,
        (
            DataType::List(s) | DataType::LargeList(s) | DataType::FixedSizeList(s, _),
            DataType::List(t) | DataType::LargeList(t) | DataType::FixedSizeList(t, _),
        ) => {
            leaf_needs_spark_cast(s.data_type(), t.data_type())
                || needs_spark_nested_cast(s.data_type(), t.data_type(), by_name)
        }
        (DataType::Map(s, _), DataType::Map(t, _)) => {
            needs_spark_nested_cast(s.data_type(), t.data_type(), by_name)
        }
        _ => false,
    }
}

#[derive(Debug)]
struct SparkNestedCastExpr {
    child: Arc<dyn PhysicalExpr>,
    target_type: DataType,
    by_name: bool,
    case_sensitive: bool,
    is_try: bool,
    ansi_mode: bool,
    session_timezone: String,
}

impl PartialEq for SparkNestedCastExpr {
    fn eq(&self, other: &Self) -> bool {
        self.child.as_ref() == other.child.as_ref()
            && self.target_type == other.target_type
            && self.by_name == other.by_name
            && self.case_sensitive == other.case_sensitive
            && self.is_try == other.is_try
            && self.ansi_mode == other.ansi_mode
            && self.session_timezone == other.session_timezone
    }
}

impl Eq for SparkNestedCastExpr {}

impl std::hash::Hash for SparkNestedCastExpr {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.child.hash(state);
        self.target_type.hash(state);
        self.by_name.hash(state);
        self.case_sensitive.hash(state);
        self.is_try.hash(state);
        self.ansi_mode.hash(state);
        self.session_timezone.hash(state);
    }
}

impl std::fmt::Display for SparkNestedCastExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CAST({} AS {:?})", self.child, self.target_type)
    }
}

impl PhysicalExpr for SparkNestedCastExpr {
    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }

    fn data_type(&self, _input_schema: &Schema) -> datafusion_common::Result<DataType> {
        Ok(self.target_type.clone())
    }

    fn nullable(&self, input_schema: &Schema) -> datafusion_common::Result<bool> {
        Ok(self.child.nullable(input_schema)? || self.is_try || !self.ansi_mode)
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.child]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> datafusion_common::Result<Arc<dyn PhysicalExpr>> {
        if children.len() != 1 {
            return datafusion_common::exec_err!(
                "SparkNestedCastExpr expects 1 child, got {}",
                children.len()
            );
        }
        Ok(Arc::new(Self {
            child: Arc::clone(&children[0]),
            target_type: self.target_type.clone(),
            by_name: self.by_name,
            case_sensitive: self.case_sensitive,
            is_try: self.is_try,
            ansi_mode: self.ansi_mode,
            session_timezone: self.session_timezone.clone(),
        }))
    }

    fn evaluate(
        &self,
        batch: &datafusion::arrow::record_batch::RecordBatch,
    ) -> datafusion_common::Result<datafusion_expr::ColumnarValue> {
        let value = self.child.evaluate(batch)?;
        match value {
            datafusion_expr::ColumnarValue::Array(arr) => {
                let cast = cast_array_spark(
                    &arr,
                    &self.target_type,
                    self.by_name,
                    self.case_sensitive,
                    self.is_try,
                    self.ansi_mode,
                    &self.session_timezone,
                )?;
                Ok(datafusion_expr::ColumnarValue::Array(cast))
            }
            datafusion_expr::ColumnarValue::Scalar(scalar) => {
                let arr = scalar.to_array_of_size(1)?;
                let cast = cast_array_spark(
                    &arr,
                    &self.target_type,
                    self.by_name,
                    self.case_sensitive,
                    self.is_try,
                    self.ansi_mode,
                    &self.session_timezone,
                )?;
                Ok(datafusion_expr::ColumnarValue::Scalar(
                    ScalarValue::try_from_array(&cast, 0)?,
                ))
            }
        }
    }
}

fn cast_array_spark(
    array: &datafusion::arrow::array::ArrayRef,
    target_type: &DataType,
    by_name: bool,
    case_sensitive: bool,
    is_try: bool,
    ansi_mode: bool,
    session_timezone: &str,
) -> datafusion_common::Result<datafusion::arrow::array::ArrayRef> {
    use datafusion::arrow::array::{
        Array, FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray,
        new_empty_array, new_null_array,
    };
    use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};

    let from = array.data_type();
    if from == target_type {
        return Ok(Arc::clone(array));
    }
    match (from, target_type) {
        (DataType::Struct(src_fields), DataType::Struct(tgt_fields)) => {
            let struct_arr = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    datafusion_common::DataFusionError::Internal(
                        "expected StructArray in nested Spark cast".to_string(),
                    )
                })?;
            let num_rows = struct_arr.len();
            let mut cols = Vec::with_capacity(tgt_fields.len());
            for (t_idx, tgt_field) in tgt_fields.iter().enumerate() {
                let src_idx = if by_name || src_fields.len() != tgt_fields.len() {
                    src_fields.iter().position(|sf| {
                        if case_sensitive {
                            sf.name() == tgt_field.name()
                        } else {
                            sail_common::utils::string::spark_case_insensitive_name_eq(
                                sf.name(),
                                tgt_field.name(),
                            )
                        }
                    })
                } else {
                    Some(t_idx)
                };
                match src_idx {
                    Some(s_idx) => {
                        cols.push(cast_array_spark(
                            struct_arr.column(s_idx),
                            tgt_field.data_type(),
                            by_name,
                            case_sensitive,
                            is_try,
                            ansi_mode,
                            session_timezone,
                        )?);
                    }
                    None => {
                        cols.push(new_null_array(tgt_field.data_type(), num_rows));
                    }
                }
            }
            Ok(Arc::new(StructArray::try_new(
                tgt_fields.clone(),
                cols,
                struct_arr.nulls().cloned(),
            )?))
        }
        (DataType::List(_), DataType::List(tgt_item)) => {
            let list_arr = array.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(
                    "expected ListArray in nested Spark cast".to_string(),
                )
            })?;
            let values = cast_array_spark(
                list_arr.values(),
                tgt_item.data_type(),
                by_name,
                case_sensitive,
                is_try,
                ansi_mode,
                session_timezone,
            )?;
            Ok(Arc::new(ListArray::try_new(
                Arc::clone(tgt_item),
                list_arr.offsets().clone(),
                values,
                list_arr.nulls().cloned(),
            )?))
        }
        (DataType::LargeList(_), DataType::LargeList(tgt_item)) => {
            let list_arr = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| {
                    datafusion_common::DataFusionError::Internal(
                        "expected LargeListArray in nested Spark cast".to_string(),
                    )
                })?;
            let values = cast_array_spark(
                list_arr.values(),
                tgt_item.data_type(),
                by_name,
                case_sensitive,
                is_try,
                ansi_mode,
                session_timezone,
            )?;
            Ok(Arc::new(LargeListArray::try_new(
                Arc::clone(tgt_item),
                list_arr.offsets().clone(),
                values,
                list_arr.nulls().cloned(),
            )?))
        }
        (DataType::FixedSizeList(_, 0), DataType::FixedSizeList(tgt_item, 0)) => {
            let list_arr = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| {
                    datafusion_common::DataFusionError::Internal(
                        "expected FixedSizeListArray in nested Spark cast".to_string(),
                    )
                })?;
            let empty_values = new_empty_array(tgt_item.data_type());
            let mut builder = datafusion::arrow::array::ArrayDataBuilder::new(target_type.clone())
                .len(list_arr.len())
                .add_child_data(empty_values.into_data());
            if let Some(nulls) = list_arr.nulls() {
                builder = builder.nulls(Some(nulls.clone()));
            }
            let data = builder.build()?;
            Ok(Arc::new(FixedSizeListArray::from(data)))
        }
        (DataType::FixedSizeList(_, src_len), DataType::FixedSizeList(tgt_item, tgt_len))
            if src_len == tgt_len =>
        {
            let list_arr = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| {
                    datafusion_common::DataFusionError::Internal(
                        "expected FixedSizeListArray in nested Spark cast".to_string(),
                    )
                })?;
            let values = cast_array_spark(
                list_arr.values(),
                tgt_item.data_type(),
                by_name,
                case_sensitive,
                is_try,
                ansi_mode,
                session_timezone,
            )?;
            Ok(Arc::new(FixedSizeListArray::try_new(
                Arc::clone(tgt_item),
                *tgt_len,
                values,
                list_arr.nulls().cloned(),
            )?))
        }
        (DataType::Map(_, _), DataType::Map(tgt_entries, keys_sorted)) => {
            let map_arr = array.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(
                    "expected MapArray in nested Spark cast".to_string(),
                )
            })?;
            let entries_arr: datafusion::arrow::array::ArrayRef =
                Arc::new(map_arr.entries().clone());
            let cast_entries = cast_array_spark(
                &entries_arr,
                tgt_entries.data_type(),
                by_name,
                case_sensitive,
                is_try,
                ansi_mode,
                session_timezone,
            )?;
            let entries_struct = cast_entries
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    datafusion_common::DataFusionError::Internal(
                        "expected StructArray for map entries in nested Spark cast".to_string(),
                    )
                })?
                .clone();
            Ok(Arc::new(MapArray::try_new(
                Arc::clone(tgt_entries),
                map_arr.offsets().clone(),
                entries_struct,
                map_arr.nulls().cloned(),
                *keys_sorted,
            )?))
        }
        (
            DataType::Timestamp(_, None) | DataType::Date32 | DataType::Date64,
            DataType::Timestamp(unit, Some(target_tz)),
        ) => {
            let ntz_micros = datafusion::arrow::compute::cast_with_options(
                array,
                &DataType::Timestamp(TimeUnit::Microsecond, None),
                &CastOptions {
                    safe: is_try || !ansi_mode,
                    ..CastOptions::default()
                },
            )?;
            let instant = if is_fixed_zero_offset_tz(session_timezone) {
                let micros = datafusion::arrow::compute::cast_with_options(
                    &ntz_micros,
                    &DataType::Int64,
                    &CastOptions {
                        safe: is_try || !ansi_mode,
                        ..CastOptions::default()
                    },
                )?;
                datafusion::arrow::compute::cast_with_options(
                    &micros,
                    &DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(target_tz))),
                    &CastOptions {
                        safe: is_try || !ansi_mode,
                        ..CastOptions::default()
                    },
                )?
            } else {
                let udf = ConvertTz::cast(is_try).with_output_timezone(Some(Arc::clone(target_tz)));
                let res = udf.invoke_with_args(ScalarFunctionArgs {
                    args: vec![
                        ColumnarValue::Scalar(ScalarValue::Utf8(Some(
                            session_timezone.to_string(),
                        ))),
                        ColumnarValue::Scalar(ScalarValue::Utf8(Some("UTC".to_string()))),
                        ColumnarValue::Array(ntz_micros),
                    ],
                    arg_fields: vec![
                        Arc::new(Field::new("from_tz", DataType::Utf8, false)),
                        Arc::new(Field::new("to_tz", DataType::Utf8, false)),
                        Arc::new(Field::new(
                            "ts",
                            DataType::Timestamp(TimeUnit::Microsecond, None),
                            true,
                        )),
                    ],
                    number_rows: array.len(),
                    return_field: Arc::new(Field::new(
                        "ts",
                        DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(target_tz))),
                        true,
                    )),
                    config_options: Arc::default(),
                })?;
                res.into_array(array.len())?
            };
            if *unit != TimeUnit::Microsecond {
                Ok(datafusion::arrow::compute::cast_with_options(
                    &instant,
                    target_type,
                    &CastOptions {
                        safe: is_try || !ansi_mode,
                        ..CastOptions::default()
                    },
                )?)
            } else {
                Ok(instant)
            }
        }
        (DataType::Timestamp(_, Some(_)), DataType::Timestamp(unit, None)) => {
            let utc_micros = datafusion::arrow::compute::cast_with_options(
                array,
                &DataType::Timestamp(TimeUnit::Microsecond, None),
                &CastOptions {
                    safe: is_try || !ansi_mode,
                    ..CastOptions::default()
                },
            )?;
            let local = if is_fixed_zero_offset_tz(session_timezone) {
                utc_micros
            } else {
                let udf = ConvertTz::cast(is_try);
                let res = udf.invoke_with_args(ScalarFunctionArgs {
                    args: vec![
                        ColumnarValue::Scalar(ScalarValue::Utf8(Some("UTC".to_string()))),
                        ColumnarValue::Scalar(ScalarValue::Utf8(Some(
                            session_timezone.to_string(),
                        ))),
                        ColumnarValue::Array(utc_micros),
                    ],
                    arg_fields: vec![
                        Arc::new(Field::new("from_tz", DataType::Utf8, false)),
                        Arc::new(Field::new("to_tz", DataType::Utf8, false)),
                        Arc::new(Field::new(
                            "ts",
                            DataType::Timestamp(TimeUnit::Microsecond, None),
                            true,
                        )),
                    ],
                    number_rows: array.len(),
                    return_field: Arc::new(Field::new(
                        "ts",
                        DataType::Timestamp(TimeUnit::Microsecond, None),
                        true,
                    )),
                    config_options: Arc::default(),
                })?;
                res.into_array(array.len())?
            };
            if *unit != TimeUnit::Microsecond {
                Ok(datafusion::arrow::compute::cast_with_options(
                    &local,
                    target_type,
                    &CastOptions {
                        safe: is_try || !ansi_mode,
                        ..CastOptions::default()
                    },
                )?)
            } else {
                Ok(local)
            }
        }
        (DataType::Timestamp(unit, Some(src_tz)), DataType::Date32) => {
            if let Some(offset) = subminute_offset_seconds(session_timezone) {
                let udf = Date::new(is_try);
                let res = udf.invoke_with_args(ScalarFunctionArgs {
                    args: vec![
                        ColumnarValue::Array(Arc::clone(array)),
                        ColumnarValue::Scalar(ScalarValue::Int32(Some(offset))),
                    ],
                    arg_fields: vec![
                        Arc::new(Field::new("ts", from.clone(), true)),
                        Arc::new(Field::new("offset", DataType::Int32, false)),
                    ],
                    number_rows: array.len(),
                    return_field: Arc::new(Field::new("date", DataType::Date32, true)),
                    config_options: Arc::default(),
                })?;
                return res.into_array(array.len());
            }
            let arrow_tz_label: Arc<str> =
                Arc::from(arrow_timezone_label(session_timezone).as_ref());
            let is_utc = matches!(
                arrow_tz_label.as_ref(),
                "UTC" | "Etc/UTC" | "Z" | "+00:00" | "-00:00"
            );
            let relabeled =
                if is_utc && matches!(unit, TimeUnit::Microsecond | TimeUnit::Nanosecond) {
                    datafusion::arrow::compute::cast_with_options(
                        array,
                        &DataType::Timestamp(*unit, None),
                        &CastOptions::default(),
                    )?
                } else if src_tz.as_ref() != arrow_tz_label.as_ref() {
                    datafusion::arrow::compute::cast_with_options(
                        array,
                        &DataType::Timestamp(*unit, Some(arrow_tz_label)),
                        &CastOptions::default(),
                    )?
                } else {
                    Arc::clone(array)
                };
            Ok(datafusion::arrow::compute::cast_with_options(
                &relabeled,
                target_type,
                &CastOptions {
                    safe: is_try || !ansi_mode,
                    ..CastOptions::default()
                },
            )?)
        }
        (
            DataType::Time32(_) | DataType::Time64(_),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) => Ok(datafusion::arrow::compute::cast_with_options(
            array,
            target_type,
            &CastOptions {
                safe: is_try,
                ..CastOptions::default()
            },
        )?),
        (from, DataType::Utf8) if leaf_needs_spark_cast(from, &DataType::Utf8) => {
            let tz_arc: Arc<str> = Arc::from(session_timezone);
            let udf = ToUtf8::new().with_timezone(Some(tz_arc));
            let res = udf.invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(Arc::clone(array))],
                arg_fields: vec![Arc::new(Field::new("x", from.clone(), true))],
                number_rows: array.len(),
                return_field: Arc::new(Field::new("x", DataType::Utf8, true)),
                config_options: Arc::default(),
            })?;
            res.into_array(array.len())
        }
        (from, DataType::LargeUtf8) if leaf_needs_spark_cast(from, &DataType::LargeUtf8) => {
            let tz_arc: Arc<str> = Arc::from(session_timezone);
            let udf = ToLargeUtf8::new().with_timezone(Some(tz_arc));
            let res = udf.invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(Arc::clone(array))],
                arg_fields: vec![Arc::new(Field::new("x", from.clone(), true))],
                number_rows: array.len(),
                return_field: Arc::new(Field::new("x", DataType::LargeUtf8, true)),
                config_options: Arc::default(),
            })?;
            res.into_array(array.len())
        }
        (from, DataType::Utf8View) if leaf_needs_spark_cast(from, &DataType::Utf8View) => {
            let tz_arc: Arc<str> = Arc::from(session_timezone);
            let udf = ToUtf8View::new().with_timezone(Some(tz_arc));
            let res = udf.invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(Arc::clone(array))],
                arg_fields: vec![Arc::new(Field::new("x", from.clone(), true))],
                number_rows: array.len(),
                return_field: Arc::new(Field::new("x", DataType::Utf8View, true)),
                config_options: Arc::default(),
            })?;
            res.into_array(array.len())
        }
        (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, DataType::Date32) => {
            let udf = Date::new(is_try || !ansi_mode);
            let res = udf.invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(Arc::clone(array))],
                arg_fields: vec![Arc::new(Field::new("x", from.clone(), true))],
                number_rows: array.len(),
                return_field: Arc::new(Field::new("x", DataType::Date32, true)),
                config_options: Arc::default(),
            })?;
            res.into_array(array.len())
        }
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Timestamp(TimeUnit::Microsecond, tz),
        ) => {
            let tz_arc: Arc<str> = Arc::from(session_timezone);
            let udf =
                Timestamp::try_new(tz.as_ref().map(|_| Arc::clone(&tz_arc)), ansi_mode, is_try)?;
            let res = udf.invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(Arc::clone(array))],
                arg_fields: vec![Arc::new(Field::new("x", from.clone(), true))],
                number_rows: array.len(),
                return_field: Arc::new(Field::new("x", target_type.clone(), true)),
                config_options: Arc::default(),
            })?;
            let out = res.into_array(array.len())?;
            if out.data_type() != target_type {
                Ok(datafusion::arrow::compute::cast_with_options(
                    &out,
                    target_type,
                    &CastOptions {
                        safe: is_try || !ansi_mode,
                        ..CastOptions::default()
                    },
                )?)
            } else {
                Ok(out)
            }
        }
        _ => Ok(datafusion::arrow::compute::cast_with_options(
            array,
            target_type,
            &CastOptions {
                safe: is_try || !ansi_mode,
                ..CastOptions::default()
            },
        )?),
    }
}
