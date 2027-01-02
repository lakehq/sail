// SPDX-License-Identifier: Apache-2.0

use std::ops::{Div, Mul};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, IntervalUnit, TimeUnit};
use datafusion_common::DFSchemaRef;
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, expr, lit, try_cast};
use sail_common::spec;
use sail_common::utils::datetime::time_unit_to_multiplier;
use sail_common_datafusion::array::container_walk::{
    StructMatchMode, validate_nested_cast_nullability,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::plan::PlanService;
use sail_common_datafusion::string_to_time::StringToTimeCast;
use sail_common_datafusion::time_truncate::{TimeTruncate, truncate_time_expr_if_needed};
use sail_common_datafusion::utils::items::ItemTaker;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use sail_function::scalar::conversion::float_to_decimal::FloatToDecimal;
use sail_function::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use sail_function::scalar::datetime::convert_tz::{ConvertTz, ConvertTzMode};
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::interval::{
    CalendarInterval, DayTimeInterval, YearMonthInterval, YearMonthIntervalMonths,
};
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::{
    TimestampToTime, cast_timestamp_ltz_to_time, cast_timestamp_ntz_to_ltz_with_unit,
};
use sail_function::scalar::r#struct::struct_rename::{
    StructRename, all_nested_structs_aligned_and_unique, build_rename_target_type,
    cast_struct_positionally, unique_struct_field_names,
};
use sail_function::scalar::variant::cast_to_variant::CastToVariant;
use sail_function::scalar::variant::variant_get::VariantGet;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::expression::predicate::spark_interval_metadata_for_expression;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_expression_cast(
        &self,
        expr: spec::Expr,
        cast_to_type: spec::DataType,
        naming: spec::CastNaming,
        is_try: bool,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        if let spec::DataType::UserDefined {
            jvm_class,
            python_class,
            ..
        } = &cast_to_type
        {
            let resolved = self
                .resolve_named_expression(expr.clone(), schema, state)
                .await?;
            let field = resolved.expr.to_field(schema)?.1;
            if let Some(metadata) = field.metadata().get(spec::SAIL_SPARK_UDT_METADATA_KEY) {
                let source: spec::SparkUdtMetadata = serde_json::from_str(metadata)
                    .map_err(|e| PlanError::internal(format!("invalid UDT metadata: {e}")))?;
                let same_type = match (&source.jvm_class, jvm_class) {
                    (Some(source), Some(target)) => source == target,
                    (None, None) => {
                        source.python_class.is_some() && source.python_class == *python_class
                    }
                    _ => false,
                };
                if same_type {
                    return Ok(resolved);
                }
                // Different JVM UDTs can accept each other's user classes through
                // inheritance. Without that hierarchy, leave them unsupported.
                if source.jvm_class.is_none() || jvm_class.is_none() {
                    return Err(PlanError::analysis(
                        "cannot cast between incompatible user-defined types",
                    ));
                }
            }
        }

        let target = self.resolve_field(
            &spec::Field {
                name: "uuid".to_string(),
                data_type: cast_to_type.clone(),
                nullable: true,
                metadata: vec![],
            },
            state,
        )?;
        if sail_common_datafusion::uuid::contains_uuid(&target) {
            let NamedExpr { expr, name, .. } =
                self.resolve_named_expression(expr, schema, state).await?;
            let name = if need_rename_cast(naming, &expr) {
                let service = self.ctx.extension::<PlanService>()?;
                let target_name = service.plan_formatter().field_to_simple_string(&target)?;
                vec![format!(
                    "{}CAST({} AS {})",
                    if is_try { "TRY_" } else { "" },
                    name.one()?,
                    target_name.to_ascii_uppercase()
                )]
            } else {
                name
            };
            let metadata = target
                .metadata()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let data_type = target.data_type().clone();
            // UUID conversion matches fields by name, just like Arrow casts. Apply
            // the ordinary Spark positional rename before either conversion.
            let source_field = expr.to_field(schema)?.1;
            let source_type = source_field.data_type().clone();
            let renamed_type = build_rename_target_type(&source_type, &data_type);
            let expr = if renamed_type != source_type {
                ScalarUDF::new_from_impl(StructRename::new(renamed_type)).call(vec![expr])
            } else {
                expr
            };
            let target = Arc::new(target);
            let uuid_cast = ScalarUDF::from(sail_common_datafusion::uuid::UuidCast::new(
                Arc::clone(&target),
                is_try,
            ));
            let expr = uuid_cast.call(vec![expr]);
            let post_uuid_field = expr.to_field(schema)?.1;
            if target.data_type().is_nested() {
                validate_nested_cast_nullability(
                    source_field.as_ref(),
                    target.as_ref(),
                    is_try || !self.config.ansi_mode,
                    StructMatchMode::Positional,
                )?;
            }
            let expr = if expr.get_type(schema)? != data_type {
                let source_type = expr.get_type(schema)?;
                let expr = cast_struct_positionally(expr, &source_type, &data_type, is_try);
                // Folding an Arrow cast can rebuild list scalars without child metadata.
                // The physical conversion is complete; retain the declared UUID identity.
                uuid_cast.call(vec![expr])
            } else {
                expr
            };
            let expr =
                truncate_time_expr_if_needed(expr, Some(post_uuid_field.as_ref()), target.as_ref());
            return Ok(NamedExpr::new(name, expr).with_metadata(metadata));
        }

        // CAST(expr AS VARIANT) → rewrite to CastToVariant UDF
        // Must intercept before resolve_data_type converts Variant to Struct.
        if matches!(cast_to_type, spec::DataType::Variant) {
            let NamedExpr { expr, name, .. } =
                self.resolve_named_expression(expr, schema, state).await?;
            let name = if need_rename_cast(naming, &expr) {
                let prefix = if is_try { "TRY_" } else { "" };
                vec![format!("{}CAST({} AS VARIANT)", prefix, name.one()?)]
            } else {
                name
            };
            let expr = ScalarUDF::new_from_impl(CastToVariant::new()).call(vec![expr]);
            return Ok(NamedExpr::new(name, expr));
        }

        // Extract the DayTimeInterval field unit before resolving to Arrow type,
        // since it determines the multiplier for numeric-to-interval casts.
        // Spark uses the end field (or start field for single-field intervals)
        // to interpret the numeric value: e.g. DayTimeIntervalType(DAY, DAY) treats
        // the value as days, while DayTimeIntervalType(DAY, SECOND) treats it as seconds.
        let day_time_interval_field = match &cast_to_type {
            spec::DataType::Interval {
                interval_unit: spec::IntervalUnit::DayTime,
                start_field,
                end_field,
            } => end_field.or(*start_field),
            _ => None,
        };
        let spark_interval_metadata = match &cast_to_type {
            spec::DataType::Interval {
                interval_unit,
                start_field,
                end_field,
            } => spec::SparkIntervalMetadata::try_new(*interval_unit, *start_field, *end_field)?,
            _ => None,
        };
        let cast_to_type = target.data_type().clone();
        let NamedExpr { expr, name, .. } =
            self.resolve_named_expression(expr, schema, state).await?;
        let expr_field = expr.to_field(schema)?.1;
        let expr_type = expr_field.data_type().clone();
        let expr_is_variant = is_variant_storage_field(expr_field.as_ref());
        if !expr_is_variant && target.data_type().is_nested() {
            validate_nested_cast_nullability(
                expr_field.as_ref(),
                &target,
                is_try || !self.config.ansi_mode,
                StructMatchMode::Positional,
            )?;
        }
        let name = if need_rename_cast(naming, &expr) {
            let service = self.ctx.extension::<PlanService>()?;
            let data_type_string = service.plan_formatter().field_to_simple_string(&target)?;
            vec![format!(
                "{}CAST({} AS {})",
                if is_try { "TRY_" } else { "" },
                name.one()?,
                data_type_string.to_ascii_uppercase()
            )]
        } else {
            name
        };
        let (expr, expr_field, expr_type) = if matches!(
            expr_type,
            DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
        )
            && !sail_common_datafusion::data_type::unwrap_dictionary_and_ree(&expr_type).is_nested()
        {
            let unpacked_dt =
                sail_common_datafusion::data_type::unwrap_dictionary_and_ree(&expr_type).clone();
            let unpacked_target = sail_common_datafusion::metadata::coerced_type_field(
                &Field::new(
                    "cast",
                    unpacked_dt.clone(),
                    sail_common_datafusion::metadata::cast_output_nullable(
                        expr_field.as_ref(),
                        &unpacked_dt,
                    ),
                ),
                &[expr_field.as_ref()],
            )?;
            let unpacked_expr = sail_common_datafusion::metadata::cast_expr_to_field(
                expr,
                expr_field.as_ref(),
                &unpacked_target,
            );
            let unpacked_field = unpacked_expr.to_field(schema)?.1;
            (unpacked_expr, unpacked_field, unpacked_dt)
        } else {
            (expr, expr_field, expr_type)
        };
        let override_string_cast = matches!(
            sail_common_datafusion::data_type::unwrap_dictionary_and_ree(&expr_type),
            DataType::Date32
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
        // Spark renders TIMESTAMP in the session time zone, whatever zone labels the values.
        let session_timezone = self.config.session_timezone_label();
        let expr = match (expr_type, cast_to_type.clone(), is_try) {
            (
                DataType::Timestamp(src_unit, None),
                DataType::Timestamp(unit, Some(timezone)),
                is_try,
            ) => {
                let tz = if timezone == session_timezone {
                    &self.config.session_timezone
                } else {
                    &timezone
                };
                if sail_common::datetime::calendar::unit_rank(src_unit)
                    > sail_common::datetime::calendar::unit_rank(unit)
                {
                    let label = Arc::from(
                        sail_common_datafusion::utils::datetime::arrow_timezone_label(tz).as_ref(),
                    );
                    let target_field = Arc::new(Field::new(
                        "cast",
                        DataType::Timestamp(unit, Some(Arc::clone(&label))),
                        true,
                    ));
                    ScalarUDF::from(
                        ConvertTz::cast(is_try)
                            .with_output_timezone(Some(label))
                            .with_target_field(Some(target_field)),
                    )
                    .call(vec![lit(tz.to_string()), lit("UTC"), expr])
                } else {
                    cast_timestamp_ntz_to_ltz_with_unit(expr, tz, unit, is_try)
                }
            }
            (
                DataType::Date32 | DataType::Date64,
                DataType::Timestamp(unit, Some(timezone)),
                is_try,
            ) => {
                let tz = if timezone == session_timezone {
                    &self.config.session_timezone
                } else {
                    &timezone
                };
                cast_timestamp_ntz_to_ltz_with_unit(expr, tz, unit, is_try)
            }
            (DataType::Timestamp(src_unit, Some(_)), DataType::Timestamp(unit, None), is_try) => {
                let tz = &self.config.session_timezone;
                if sail_common::utils::datetime::is_fixed_zero_offset_timezone(tz)
                    && sail_common::datetime::calendar::unit_rank(src_unit)
                        <= sail_common::datetime::calendar::unit_rank(unit)
                {
                    if is_try {
                        try_cast(expr, DataType::Timestamp(unit, None))
                    } else {
                        cast(expr, DataType::Timestamp(unit, None))
                    }
                } else {
                    let target_field =
                        Arc::new(Field::new("cast", DataType::Timestamp(unit, None), true));
                    ScalarUDF::from(ConvertTz::cast(is_try).with_target_field(Some(target_field)))
                        .call(vec![lit("UTC"), lit(tz.to_string()), expr])
                }
            }
            (
                DataType::Timestamp(_, Some(_)),
                to @ (DataType::Time32(_) | DataType::Time64(_)),
                is_try,
            ) => cast_timestamp_ltz_to_time(expr, to, &self.config.session_timezone, is_try),
            (_, to, is_try) if expr_is_variant => {
                let service = self.ctx.extension::<PlanService>()?;
                let data_type_string = service.plan_formatter().data_type_to_simple_string(&to)?;
                ScalarUDF::new_from_impl(VariantGet::new(
                    is_try,
                    Arc::clone(&self.config.session_timezone),
                ))
                .call(vec![expr, lit("$"), lit(data_type_string)])
            }
            (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, DataType::Int32, false)
                if !self.config.ansi_mode =>
            {
                ScalarUDF::new_from_impl(CastStringToInt32::new()).call(vec![expr])
            }
            (from, DataType::Timestamp(time_unit, _) | DataType::Duration(time_unit), _)
                if from.is_numeric() =>
            {
                let multiplier = match (day_time_interval_field, &cast_to_type) {
                    (Some(field), DataType::Duration(_)) => day_time_field_to_microseconds(field),
                    _ => time_unit_to_multiplier(&time_unit),
                };
                cast(expr.mul(lit(multiplier)), cast_to_type)
            }
            (DataType::Timestamp(time_unit, _) | DataType::Duration(time_unit), to, _)
                if to.is_numeric() =>
            {
                cast(
                    lit(1.0)
                        .div(lit(time_unit_to_multiplier(&time_unit)))
                        .mul(cast(expr, DataType::Int64)),
                    to,
                )
            }
            (DataType::Interval(IntervalUnit::YearMonth), to, is_try) if to.is_integer() => {
                let interval_metadata = expr_field
                    .metadata()
                    .get(spec::SAIL_SPARK_INTERVAL_METADATA_KEY)
                    .map(|value| spec::SparkIntervalMetadata::from_json(value))
                    .transpose()?;
                let months = ScalarUDF::from(YearMonthIntervalMonths::new()).call(vec![expr]);
                let value = if matches!(
                    interval_metadata,
                    Some(spec::SparkIntervalMetadata::YearMonth {
                        end_field: spec::YearMonthIntervalField::Year,
                        ..
                    })
                ) {
                    months / lit(12_i32)
                } else {
                    months
                };
                if is_try {
                    try_cast(value, to)
                } else {
                    cast(value, to)
                }
            }
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Interval(IntervalUnit::YearMonth),
                _,
            ) => ScalarUDF::new_from_impl(YearMonthInterval::new(spark_interval_metadata, is_try))
                .call(vec![expr]),
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Duration(TimeUnit::Microsecond),
                _,
            ) => ScalarUDF::new_from_impl(DayTimeInterval::new(spark_interval_metadata, is_try))
                .call(vec![expr]),
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Interval(IntervalUnit::MonthDayNano),
                _,
            ) => ScalarUDF::new_from_impl(CalendarInterval::default()).call(vec![expr]),
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Date32,
                is_try,
            ) => ScalarUDF::new_from_impl(Date::new(is_try || !self.config.ansi_mode))
                .call(vec![expr]),
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Timestamp(unit, tz),
                is_try,
            ) => Arc::new(ScalarUDF::new_from_impl(
                Timestamp::try_new(
                    tz.map(|_| Arc::clone(&self.config.session_timezone)),
                    self.config.ansi_mode,
                    is_try,
                )?
                .with_time_unit(unit),
            ))
            .call(vec![expr]),
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Time32(_) | DataType::Time64(_),
                is_try,
            ) => ScalarUDF::from(StringToTimeCast::new(
                Arc::new(target.clone()),
                is_try || !self.config.ansi_mode,
            ))
            .call(vec![expr]),
            (_, DataType::Utf8, _) if override_string_cast => ScalarUDF::new_from_impl(
                ToUtf8::new().with_timezone(Some(Arc::clone(&self.config.session_timezone))),
            )
            .call(spark_string_cast_arguments(expr, schema)?),
            (_, DataType::LargeUtf8, _) if override_string_cast => ScalarUDF::new_from_impl(
                ToLargeUtf8::new().with_timezone(Some(Arc::clone(&self.config.session_timezone))),
            )
            .call(spark_string_cast_arguments(expr, schema)?),
            (_, DataType::Utf8View, _) if override_string_cast => ScalarUDF::new_from_impl(
                ToUtf8View::new().with_timezone(Some(Arc::clone(&self.config.session_timezone))),
            )
            .call(spark_string_cast_arguments(expr, schema)?),
            (from, to, _)
                if !all_nested_structs_aligned_and_unique(&from, &to)
                    && !matches!(
                        sail_common_datafusion::data_type::unwrap_dictionary_and_ree(&from),
                        DataType::Union(_, _)
                    ) =>
            {
                cast_struct_positionally(expr, &from, &to, is_try)
            }
            (DataType::Float32 | DataType::Float64, DataType::Decimal128(precision, scale), _) => {
                ScalarUDF::new_from_impl(FloatToDecimal::new(
                    precision,
                    scale,
                    is_try || !self.config.ansi_mode,
                ))
                .call(vec![expr])
            }
            (
                from,
                DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale),
                _,
            ) if from.is_numeric()
                && !self.config.ansi_mode
                && (is_try || decimal_cast_can_overflow(&from, precision, scale)) =>
            {
                try_cast(expr, cast_to_type)
            }
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Decimal128(..) | DataType::Decimal256(..),
                _,
            ) if !self.config.ansi_mode => try_cast(expr, cast_to_type),
            (_, to, true) => try_cast(expr, to),
            (_, to, _) => cast(expr, to),
        };
        let mut target_metadata = Vec::new();
        if let Some(metadata) = spark_interval_metadata {
            target_metadata.push((
                spec::SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                metadata.to_json()?,
            ));
        }
        if let Some(precision) = target
            .metadata()
            .get(sail_common_datafusion::metadata::SPARK_TIME_PRECISION_METADATA_KEY)
        {
            target_metadata.push((
                sail_common_datafusion::metadata::SPARK_TIME_PRECISION_METADATA_KEY.to_string(),
                precision.clone(),
            ));
        }
        let current_field = expr.to_field(schema)?.1;
        let target_metadata_differs = target_metadata
            .iter()
            .any(|(key, value)| current_field.metadata().get(key) != Some(value));
        let type_metadata_differs = sail_common_datafusion::metadata::TYPE_METADATA_KEYS
            .iter()
            .any(|&key| current_field.metadata().get(key) != target.metadata().get(key));
        let out_nullable = current_field.is_nullable()
            || sail_common_datafusion::metadata::cast_output_nullable(
                expr_field.as_ref(),
                current_field.data_type(),
            );
        let nullability_differs = out_nullable != current_field.is_nullable();
        let expr = if (target_metadata_differs || type_metadata_differs || nullability_differs)
            && unique_struct_field_names(current_field.data_type()) == *current_field.data_type()
        {
            // Attach target TYPE_METADATA_KEYS and output nullability directly onto the
            // Cast/TryCast node before TimeTruncate and optimizer lowering (such as
            // StringToTimeCast), using a non-empty target field name so DataFusion never treats
            // the cast as `is_type_only`.
            let mut field_metadata = sail_common_datafusion::metadata::sync_top_level_type_metadata(
                current_field.metadata(),
                target.metadata(),
            );
            for (key, value) in &target_metadata {
                field_metadata.insert(key.clone(), value.clone());
            }
            let field_name = if current_field.name().is_empty() {
                "cast"
            } else {
                current_field.name().as_str()
            };
            let field = Arc::new(
                Field::new(field_name, current_field.data_type().clone(), out_nullable)
                    .with_metadata(field_metadata),
            );
            match expr {
                expr::Expr::Cast(cast) => {
                    expr::Expr::Cast(expr::Cast::new_from_field(cast.expr, field))
                }
                expr::Expr::TryCast(cast) => {
                    expr::Expr::TryCast(expr::TryCast::new_from_field(cast.expr, field))
                }
                expr => expr::Expr::Cast(expr::Cast::new_from_field(Box::new(expr), field)),
            }
        } else {
            expr
        };
        let expr = truncate_time_expr_if_needed(expr, Some(expr_field.as_ref()), &target);
        Ok(if !target_metadata.is_empty() {
            NamedExpr::new(name, expr).with_metadata(target_metadata)
        } else {
            NamedExpr::new(name, expr)
        })
    }
}

fn decimal_cast_can_overflow(from: &DataType, precision: u8, scale: i8) -> bool {
    let integer_digits = i16::from(precision) - i16::from(scale);
    match from {
        DataType::Decimal128(from_precision, from_scale)
        | DataType::Decimal256(from_precision, from_scale) => {
            let source_integer_digits = i16::from(*from_precision) - i16::from(*from_scale);
            integer_digits < source_integer_digits
                || (integer_digits == source_integer_digits && scale < *from_scale)
        }
        DataType::Int8 | DataType::UInt8 => scale < 0 || integer_digits < 3,
        DataType::Int16 | DataType::UInt16 => scale < 0 || integer_digits < 5,
        DataType::Int32 | DataType::UInt32 => scale < 0 || integer_digits < 10,
        DataType::Int64 | DataType::UInt64 => scale < 0 || integer_digits < 20,
        _ => true,
    }
}

fn spark_string_cast_arguments(
    expr: expr::Expr,
    schema: &DFSchemaRef,
) -> PlanResult<Vec<expr::Expr>> {
    let interval = spark_interval_metadata_for_expression(&expr, schema)?;
    let mut arguments = vec![expr];
    if let Some(interval) = interval {
        // Physical expression serialization does not preserve intermediate field metadata.
        arguments.push(lit(interval.to_json()?));
    }
    Ok(arguments)
}

fn day_time_field_to_microseconds(field: spec::IntervalFieldType) -> i64 {
    match field {
        spec::IntervalFieldType::Day => 86_400_000_000,
        spec::IntervalFieldType::Hour => 3_600_000_000,
        spec::IntervalFieldType::Minute => 60_000_000,
        // Second, or Year/Month (shouldn't appear for DayTime intervals)
        _ => 1_000_000,
    }
}

/// Whether the cast is named `CAST(... AS ...)` rather than after its child expression.
///
/// Spark keeps the name of the child only for a cast at the top of a projection item, and
/// the DataFrame API looks through a whole chain of casts for the named expression while
/// SQL looks through a single cast.
fn need_rename_cast(naming: spec::CastNaming, expr: &expr::Expr) -> bool {
    match naming {
        spec::CastNaming::Cast => true,
        spec::CastNaming::SqlProjectionItem => !is_named_expression(expr),
        spec::CastNaming::DataFrameProjectionItem => match expr {
            expr::Expr::Cast(cast) => need_rename_cast(naming, cast.expr.as_ref()),
            expr::Expr::TryCast(try_cast) => need_rename_cast(naming, try_cast.expr.as_ref()),
            expr::Expr::ScalarFunction(function)
                if function.func.inner().is::<FloatToDecimal>()
                    || function.func.inner().is::<TimeTruncate>()
                    || function.func.inner().is::<StringToTimeCast>()
                    || function.func.inner().is::<StructRename>()
                    || function.func.inner().is::<TimestampToTime>() =>
            {
                function
                    .args
                    .first()
                    .is_none_or(|x| need_rename_cast(naming, x))
            }
            expr::Expr::ScalarFunction(function)
                if function
                    .func
                    .inner()
                    .downcast_ref::<ConvertTz>()
                    .is_some_and(|tz| tz.mode() != ConvertTzMode::Function) =>
            {
                function
                    .args
                    .get(2)
                    .is_none_or(|x| need_rename_cast(naming, x))
            }
            expr::Expr::ScalarFunction(function)
                if function
                    .func
                    .inner()
                    .is::<sail_common_datafusion::uuid::UuidCast>() =>
            {
                function.args.first().is_none_or(|argument| {
                    if let expr::Expr::ScalarFunction(rename) = argument
                        && rename.func.inner().is::<StructRename>()
                    {
                        rename
                            .args
                            .first()
                            .is_none_or(|x| need_rename_cast(naming, x))
                    } else {
                        need_rename_cast(naming, argument)
                    }
                })
            }
            _ => !is_named_expression(expr),
        },
    }
}

fn is_named_expression(expr: &expr::Expr) -> bool {
    matches!(
        expr,
        expr::Expr::Alias(_) | expr::Expr::Column(_) | expr::Expr::OuterReferenceColumn(..)
    )
}
