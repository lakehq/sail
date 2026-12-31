// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Fields, IntervalUnit, TimeUnit};
use datafusion::functions::expr_fn::{character_length, concat, lpad, right, to_hex, trim};
use datafusion::functions::regex::expr_fn::regexp_replace;
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::{Expr, ExprSchemable, ScalarUDF, cast, expr, lit, try_cast, when};
use sail_common::geoarrow::extension::GeoArrowWkbType;
use sail_common::spec;
use sail_common::utils::datetime::{MICROS_PER_DAY, MICROS_PER_SECOND};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::plan::PlanService;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use sail_function::scalar::conversion::float_to_decimal::FloatToDecimal;
use sail_function::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::interval::{
    CalendarInterval, DayTimeInterval, YearMonthInterval, YearMonthIntervalMonths,
};
use sail_function::scalar::datetime::make_ym_interval::MakeYmInterval;
use sail_function::scalar::datetime::time::Time;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::{
    cast_seconds_to_numeric, cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz,
    cast_timestamp_numeric,
};
use sail_function::scalar::datetime::timestamp_now::TimestampNow;
use sail_function::scalar::math::unhex::UnHex;
use sail_function::scalar::r#struct::struct_rename::StructRename;
use sail_function::scalar::variant::cast_to_variant::CastToVariant;
use sail_function::scalar::variant::variant_get::VariantGet;
use sail_logical_plan::row_level::{StructFieldAlignment, align_row_level_value, needs_spark_cast};
use sail_logical_plan::store_assignment::legacy_integer_cast;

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
                name: "cast".to_string(),
                data_type: cast_to_type.clone(),
                nullable: true,
                metadata: vec![],
            },
            state,
        )?;
        let NamedExpr { expr, name, .. } =
            self.resolve_named_expression(expr, schema, state).await?;
        let expr_field = expr.to_field(schema)?.1;
        let expr_type = expr_field.data_type().clone();
        let expr_is_variant = is_variant_storage_field(expr_field.as_ref());
        let to_geo = target.extension_type_name() == Some(GeoArrowWkbType::NAME);
        let from_geo = expr_field.extension_type_name() == Some(GeoArrowWkbType::NAME);
        // Spatial values have binary storage. Spark allows casts between compatible
        // spatial types but requires explicit constructors to convert to or from WKB.
        if !expr_type.is_null() && (from_geo || to_geo) {
            if from_geo != to_geo {
                return Err(PlanError::analysis(
                    "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast between spatial and non-spatial types",
                ));
            }
            let from = expr_field.try_extension_type::<GeoArrowWkbType>()?.metadata;
            let to = target.try_extension_type::<GeoArrowWkbType>()?.metadata;
            if from.crs != to.crs && (to.crs.is_some() || from.edges != to.edges) {
                return Err(PlanError::analysis(
                    "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Incompatible spatial reference systems",
                ));
            }
        }
        if sail_common_datafusion::uuid::contains_uuid(&target) || to_geo {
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
            if to_geo {
                let target = Arc::new(target.with_nullable(expr_field.is_nullable()));
                let expr = expr::Expr::Cast(expr::Cast::new_from_field(Box::new(expr), target));
                return Ok(NamedExpr::new(name, expr).with_metadata(metadata));
            }
            let data_type = target.data_type().clone();
            // UUID conversion matches fields by name, just like Arrow casts. Apply
            // the ordinary Spark positional rename before either conversion.
            let renamed_type = build_rename_target_type(&expr_type, &data_type);
            let expr = if renamed_type != expr_type {
                ScalarUDF::new_from_impl(StructRename::new(renamed_type)).call(vec![expr])
            } else {
                expr
            };
            let target = Arc::new(target);
            let uuid_cast =
                ScalarUDF::from(sail_common_datafusion::uuid::UuidCast::new(target, is_try));
            let expr = uuid_cast.call(vec![expr]);
            let expr = if expr.get_type(schema)? != data_type {
                let source_type = expr.get_type(schema)?;
                let expr = cast_struct_positionally(
                    expr,
                    &source_type,
                    &data_type,
                    is_try,
                    &self.config.session_timezone_label(),
                )?;
                // Folding an Arrow cast can rebuild list scalars without child metadata.
                // The physical conversion is complete; retain the declared UUID identity.
                uuid_cast.call(vec![expr])
            } else {
                expr
            };
            return Ok(NamedExpr::new(name, expr).with_metadata(metadata));
        }

        // CAST(expr AS VARIANT) → rewrite to CastToVariant UDF
        // Must intercept before resolve_data_type converts Variant to Struct.
        if matches!(cast_to_type, spec::DataType::Variant) {
            let name = if need_rename_cast(naming, &expr) {
                let prefix = if is_try { "TRY_" } else { "" };
                vec![format!("{}CAST({} AS VARIANT)", prefix, name.one()?)]
            } else {
                name
            };
            let expr = if matches!(expr_type, DataType::Time32(_) | DataType::Time64(_)) {
                if !is_try {
                    return Err(PlanError::analysis(
                        "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast TIME to VARIANT",
                    ));
                }
                ScalarUDF::from(CastToVariant::new()).call(vec![lit(ScalarValue::Null)])
            } else if expr_is_variant {
                expr
            } else {
                ScalarUDF::new_from_impl(CastToVariant::new()).call(vec![expr])
            };
            return Ok(NamedExpr::new(name, expr));
        }

        let spark_interval_metadata = match &cast_to_type {
            spec::DataType::Interval {
                interval_unit,
                start_field,
                end_field,
            } => spec::SparkIntervalMetadata::try_new(*interval_unit, *start_field, *end_field)?,
            _ => None,
        };
        let cast_to_type = self.resolve_data_type(&cast_to_type, state)?;
        let name = if need_rename_cast(naming, &expr) {
            let service = self.ctx.extension::<PlanService>()?;
            let data_type_string = service
                .plan_formatter()
                .data_type_to_simple_string(&cast_to_type)?;
            vec![format!(
                "{}CAST({} AS {})",
                if is_try { "TRY_" } else { "" },
                name.one()?,
                data_type_string.to_ascii_uppercase()
            )]
        } else {
            name
        };
        let override_string_cast = matches!(
            expr_type,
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
        // Spark renders TIMESTAMP in the session time zone, whatever zone labels the values.
        let session_timezone = self.config.session_timezone_label();
        let legacy = !self.config.ansi_mode && !is_try;
        let safe = is_try || legacy;
        let expr = match (expr_type, cast_to_type.clone(), is_try) {
            (
                DataType::Timestamp(_, None),
                DataType::Timestamp(TimeUnit::Microsecond, Some(timezone)),
                is_try,
            ) => cast_timestamp_ntz_to_ltz(
                expr,
                if timezone == session_timezone {
                    &self.config.session_timezone
                } else {
                    &timezone
                },
                is_try,
            ),
            (DataType::Timestamp(_, Some(_)), DataType::Timestamp(unit, None), is_try) => {
                let local = cast_timestamp_ltz_to_ntz(expr, &self.config.session_timezone, is_try);
                if unit == TimeUnit::Microsecond {
                    local
                } else {
                    cast(local, cast_to_type)
                }
            }
            // Spark takes the date in the session time zone, whatever zone labels the values. The
            // analyzer converts a cast, and unwraps it in a comparison with a DATE constant, but
            // not a `try_cast`.
            (DataType::Timestamp(unit, Some(_)), DataType::Date32, true) => try_cast(
                cast(
                    expr,
                    DataType::Timestamp(unit, Some(Arc::clone(&session_timezone))),
                ),
                DataType::Date32,
            ),
            (_, to, is_try) if expr_is_variant => {
                let service = self.ctx.extension::<PlanService>()?;
                let data_type_string = service.plan_formatter().data_type_to_simple_string(&to)?;
                ScalarUDF::new_from_impl(VariantGet::new(is_try, session_timezone)).call(vec![
                    expr,
                    lit("$"),
                    lit(data_type_string),
                ])
            }
            (from, DataType::Null, _) if !from.is_null() => {
                return Err(invalid_cast(&from, &cast_to_type));
            }
            (from, DataType::Date32, _) if from.is_numeric() => {
                return Err(invalid_cast(&from, &cast_to_type));
            }
            (from, to, _) if to.is_list() && !from.is_list() && !from.is_null() => {
                return Err(invalid_cast(&from, &to));
            }
            (from, to, _) if from.is_signed_integer() && to.is_binary() && legacy => {
                integer_to_binary(expr, &from)
            }
            (from, to, _) if from.is_numeric() && to.is_binary() => {
                return Err(invalid_cast(&from, &to));
            }
            (from, DataType::Boolean, _) if from.is_decimal() => {
                expr.not_eq(lit(ScalarValue::new_zero(&from)?))
            }
            (DataType::Boolean, to, _) if to.is_decimal() => {
                cast_or_try(cast(expr, DataType::Int8), to, safe)
            }
            (DataType::Timestamp(_, Some(_)), DataType::Boolean, _) if legacy => {
                cast(expr, DataType::Int64).not_eq(lit(0_i64))
            }
            (DataType::Boolean, DataType::Timestamp(_, Some(_)), _) if legacy => {
                cast(cast(expr, DataType::Int64), cast_to_type)
            }
            (from, to, _) if legacy && from.is_string() && to.is_signed_integer() => {
                if to == DataType::Int64 {
                    // A missing integral part, as in "-.5", truncates to zero.
                    let value = regexp_replace(
                        expr,
                        lit(r"^\s*([+-]?)([0-9]*)\.[0-9]*\s*$"),
                        lit("${1}0${2}"),
                        None,
                    );
                    try_cast(value, to)
                } else {
                    let value = ScalarUDF::from(CastStringToInt32::new()).call(vec![expr]);
                    if to == DataType::Int32 {
                        value
                    } else {
                        try_cast(value, to)
                    }
                }
            }
            (from, to, _) if from.is_string() && to.is_floating() => {
                let value = regexp_replace(expr, lit(r"([0-9.])[dDfF]\s*$"), lit("${1}"), None);
                cast_or_try(value, to, safe)
            }
            (from, DataType::Boolean, _) if from.is_string() && legacy => {
                try_cast(expr, cast_to_type)
            }
            (from, to, _)
                if legacy
                    && to.is_signed_integer()
                    && (from.is_decimal()
                        || from.is_floating()
                        || (from.is_signed_integer()
                            && from.primitive_width() > to.primitive_width())) =>
            {
                legacy_integer_cast(expr, &from, &to)?
            }
            (from, DataType::Time32(_) | DataType::Time64(_), _) if from.is_string() => {
                let time = ScalarUDF::from(Time::new(safe)).call(vec![trim(vec![expr])]);
                cast(time, cast_to_type)
            }
            (
                DataType::Time32(_) | DataType::Time64(_),
                DataType::Timestamp(TimeUnit::Microsecond, zone),
                _,
            ) => {
                // Spark combines the time of day with the query's current date in
                // the session zone, then resolves the resulting local timestamp.
                let now = ScalarUDF::from(TimestampNow::new(
                    Arc::clone(&session_timezone),
                    TimeUnit::Microsecond,
                ))
                .call(vec![]);
                let days = cast(cast(now, DataType::Date32), DataType::Int64);
                let micros = cast(
                    cast(expr, DataType::Time64(TimeUnit::Microsecond)),
                    DataType::Int64,
                );
                let local = cast(
                    days * lit(MICROS_PER_DAY) + micros,
                    DataType::Timestamp(TimeUnit::Microsecond, None),
                );
                if zone.is_some() {
                    cast_timestamp_ntz_to_ltz(local, &self.config.session_timezone, safe)
                } else {
                    local
                }
            }
            (from, to @ DataType::Timestamp(_, _), _) if from.is_numeric() => {
                // TRY_CAST returns NULL for finite floating overflow. A legacy
                // CAST instead saturates, as in the timestamp function.
                let value = if is_try && from.is_floating() {
                    let micros =
                        cast(expr.clone(), DataType::Float64) * lit(MICROS_PER_SECOND as f64);
                    let valid = micros.between(lit(i64::MIN as f64), lit(i64::MAX as f64));
                    when(valid, expr).end()?
                } else {
                    expr
                };
                cast_timestamp_numeric(value, &from, &to, safe)?
            }
            (from @ DataType::Timestamp(_, _), to, _) if to.is_numeric() => {
                cast_timestamp_numeric(expr, &from, &to, safe)?
            }
            (DataType::Time32(unit) | DataType::Time64(unit), to, _)
                if to.is_integer() || to.is_decimal() =>
            {
                cast_seconds_to_numeric(expr, &unit, &to, false, safe)
            }
            (
                from,
                DataType::Duration(TimeUnit::Microsecond)
                | DataType::Interval(IntervalUnit::YearMonth),
                _,
            ) if from.is_integer() || from.is_decimal() => {
                let multiplier = interval_multiplier(spark_interval_metadata);
                if matches!(cast_to_type, DataType::Duration(_)) {
                    let micros = scale_interval(expr, &from, multiplier, DataType::Int64, is_try);
                    cast(micros, cast_to_type)
                } else {
                    let months = scale_interval(expr, &from, multiplier, DataType::Int32, is_try);
                    ScalarUDF::from(MakeYmInterval::new()).call(vec![lit(0_i32), months])
                }
            }
            (DataType::Duration(unit), to, _) if to.is_integer() || to.is_decimal() => {
                let metadata = spark_interval_metadata_for_expression(&expr, schema)?;
                match metadata {
                    Some(spec::SparkIntervalMetadata::DayTime {
                        end_field:
                            spec::DayTimeIntervalField::Day
                            | spec::DayTimeIntervalField::Hour
                            | spec::DayTimeIntervalField::Minute,
                        ..
                    }) => {
                        let whole =
                            cast(expr, DataType::Int64) / lit(interval_multiplier(metadata));
                        cast_or_try(whole, to, is_try)
                    }
                    _ => cast_seconds_to_numeric(expr, &unit, &to, false, is_try),
                }
            }
            (DataType::Interval(IntervalUnit::YearMonth), to, _)
                if to.is_integer() || to.is_decimal() =>
            {
                let metadata = spark_interval_metadata_for_expression(&expr, schema)?;
                let months = ScalarUDF::from(YearMonthIntervalMonths::new()).call(vec![expr]);
                let value = if interval_multiplier(metadata) == 12 {
                    months / lit(12_i32)
                } else {
                    months
                };
                cast_or_try(value, to, is_try)
            }
            (from, to, _)
                if (matches!(
                    from,
                    DataType::Time32(_)
                        | DataType::Time64(_)
                        | DataType::Duration(_)
                        | DataType::Interval(_)
                ) && to.is_numeric())
                    || (from.is_numeric()
                        && matches!(
                            to,
                            DataType::Time32(_)
                                | DataType::Time64(_)
                                | DataType::Duration(_)
                                | DataType::Interval(_)
                        )) =>
            {
                return Err(invalid_cast(&from, &to));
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
                DataType::Timestamp(TimeUnit::Microsecond, tz),
                is_try,
            ) => Arc::new(ScalarUDF::new_from_impl(Timestamp::try_new(
                tz.map(|_| Arc::clone(&self.config.session_timezone)),
                self.config.ansi_mode,
                is_try,
            )?))
            .call(vec![expr]),
            (DataType::Decimal128(_, scale), to, _) if legacy && scale > 6 && to.is_string() => {
                let text = legacy_decimal_string(expr, scale)?;
                if to == DataType::Utf8 {
                    text
                } else {
                    cast(text, to)
                }
            }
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
                if (from.is_nested()
                    && to.is_nested()
                    && from != to
                    && (!self.config.ansi_mode || needs_spark_cast(&from, &to)))
                    || needs_struct_field_rename(&from, &to)
                    || unique_struct_field_names(&to) != to =>
            {
                cast_struct_positionally_with_alignment(
                    expr,
                    &from,
                    &to,
                    if !is_try && !self.config.ansi_mode {
                        StructFieldAlignment::LegacyCast
                    } else {
                        StructFieldAlignment::Cast { is_try }
                    },
                    &self.config.session_timezone_label(),
                )?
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
        Ok(match spark_interval_metadata {
            Some(metadata) => {
                let metadata = metadata.to_json()?;
                // Nested expressions consume the Expr without its NamedExpr metadata.
                // Keep the target qualifier on the cast field as well as the projection.
                let field = expr.to_field(schema)?.1;
                let mut field_metadata = field.metadata().clone();
                field_metadata.insert(
                    spec::SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                    metadata.clone(),
                );
                let field = Arc::new(field.as_ref().clone().with_metadata(field_metadata));
                let expr = match expr {
                    expr::Expr::Cast(cast) => {
                        expr::Expr::Cast(expr::Cast::new_from_field(cast.expr, field))
                    }
                    expr::Expr::TryCast(cast) => {
                        expr::Expr::TryCast(expr::TryCast::new_from_field(cast.expr, field))
                    }
                    expr => expr::Expr::Cast(expr::Cast::new_from_field(Box::new(expr), field)),
                };
                NamedExpr::new(name, expr).with_metadata(vec![(
                    spec::SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                    metadata,
                )])
            }
            None => NamedExpr::new(name, expr),
        })
    }
}

/// DataFusion's nested casts retrieve children by name, even when names repeat.
/// Use unique names during conversion, then restore the requested SQL names.
pub(in crate::resolver) fn cast_struct_positionally(
    expr: expr::Expr,
    from: &DataType,
    to: &DataType,
    is_try: bool,
    timezone: &str,
) -> PlanResult<expr::Expr> {
    cast_struct_positionally_with_alignment(
        expr,
        from,
        to,
        StructFieldAlignment::Cast { is_try },
        timezone,
    )
}

pub(in crate::resolver) fn cast_struct_positionally_with_alignment(
    expr: expr::Expr,
    from: &DataType,
    to: &DataType,
    alignment: StructFieldAlignment,
    timezone: &str,
) -> PlanResult<expr::Expr> {
    let target = unique_struct_field_names(to);
    let renamed_type = build_rename_target_type(from, &target);
    let prepare_for_cast = &target != to && renamed_type != target;
    let renamed = if &renamed_type != from || prepare_for_cast {
        let arguments = if prepare_for_cast {
            vec![expr, lit(true)]
        } else {
            vec![expr]
        };
        ScalarUDF::new_from_impl(StructRename::new(renamed_type.clone())).call(arguments)
    } else {
        expr
    };
    let converted = if renamed_type == target {
        renamed
    } else if matches!(
        alignment,
        StructFieldAlignment::LegacyCast | StructFieldAlignment::StoreAssignment { .. }
    ) || needs_spark_cast(&renamed_type, &target)
    {
        align_row_level_value(renamed, &renamed_type, &target, true, alignment, timezone)?
    } else if matches!(alignment, StructFieldAlignment::Cast { is_try: true }) {
        try_cast(renamed, target.clone())
    } else {
        cast(renamed, target.clone())
    };
    Ok(if &target != to {
        ScalarUDF::new_from_impl(StructRename::new(to.clone())).call(vec![converted])
    } else {
        converted
    })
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
            let mut names = std::collections::HashSet::new();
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

/// Returns true if the cast from `from` to `to` involves a Struct
/// (possibly nested in a List/LargeList/FixedSizeList/Map) whose field names
/// don't share enough overlap for DataFusion's struct cast validator.
fn needs_struct_field_rename(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        (DataType::Struct(a), DataType::Struct(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b.iter())
                    .any(|(fa, fb)| fa.name() != fb.name())
        }
        (DataType::List(a), DataType::List(b))
        | (DataType::LargeList(a), DataType::LargeList(b)) => {
            needs_struct_field_rename(a.data_type(), b.data_type())
        }
        (DataType::FixedSizeList(a, sa), DataType::FixedSizeList(b, sb)) if sa == sb => {
            needs_struct_field_rename(a.data_type(), b.data_type())
        }
        (DataType::Map(a, _), DataType::Map(b, _)) => {
            needs_struct_field_rename(a.data_type(), b.data_type())
        }
        _ => false,
    }
}

/// Build a target type that has the names from `to` but the data types from
/// `from`. The result is what `StructRename` produces; the subsequent
/// regular CAST then handles any leaf-type conversion.
pub(in crate::resolver) fn build_rename_target_type(from: &DataType, to: &DataType) -> DataType {
    // VARIANT is a single Spark value. Its binary value and metadata fields
    // can be stored in either order and must keep their physical names.
    if sail_common_datafusion::variant::variant_storage_types_equivalent(from, to)
        && (sail_common_datafusion::variant::is_marked_variant_storage_type(from)
            || sail_common_datafusion::variant::is_marked_variant_storage_type(to))
    {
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
                            build_rename_target_type(src.data_type(), tgt.data_type()),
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
                build_rename_target_type(src.data_type(), tgt.data_type()),
                src.is_nullable(),
            )
            .with_metadata(src.metadata().clone()),
        )),
        (DataType::LargeList(src), DataType::LargeList(tgt)) => DataType::LargeList(Arc::new(
            Field::new(
                tgt.name(),
                build_rename_target_type(src.data_type(), tgt.data_type()),
                src.is_nullable(),
            )
            .with_metadata(src.metadata().clone()),
        )),
        (DataType::FixedSizeList(src, sa), DataType::FixedSizeList(tgt, _)) => {
            DataType::FixedSizeList(
                Arc::new(
                    Field::new(
                        tgt.name(),
                        build_rename_target_type(src.data_type(), tgt.data_type()),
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
                    build_rename_target_type(src.data_type(), tgt.data_type()),
                    src.is_nullable(),
                )
                .with_metadata(src.metadata().clone()),
            ),
            *sorted,
        ),
        // Leaves: keep the source data type unchanged.
        _ => from.clone(),
    }
}

fn invalid_cast(from: &DataType, to: &DataType) -> PlanError {
    PlanError::analysis(format!(
        "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast {from} to {to}"
    ))
}

fn cast_or_try(value: Expr, to: DataType, safe: bool) -> Expr {
    if safe {
        try_cast(value, to)
    } else {
        cast(value, to)
    }
}

// The trailing field gives the numeric unit. Physical values are months or microseconds.
fn interval_multiplier(metadata: Option<spec::SparkIntervalMetadata>) -> i64 {
    match metadata {
        Some(spec::SparkIntervalMetadata::YearMonth { end_field, .. }) => match end_field {
            spec::YearMonthIntervalField::Year => 12,
            spec::YearMonthIntervalField::Month => 1,
        },
        Some(spec::SparkIntervalMetadata::DayTime { end_field, .. }) => match end_field {
            spec::DayTimeIntervalField::Day => 86_400_000_000,
            spec::DayTimeIntervalField::Hour => 3_600_000_000,
            spec::DayTimeIntervalField::Minute => 60_000_000,
            spec::DayTimeIntervalField::Second => 1_000_000,
        },
        None => 1,
    }
}

fn scale_interval(
    value: Expr,
    from: &DataType,
    multiplier: i64,
    target: DataType,
    is_try: bool,
) -> Expr {
    // Widen before multiplication so even BIGINT * micros-per-day fits, then
    // round once (HALF_UP) at the physical unit before checking the target width.
    let scale = match from {
        DataType::Decimal128(_, scale) | DataType::Decimal256(_, scale) => *scale,
        _ => 0,
    };
    let widened = cast(value, DataType::Decimal256(38, scale));
    let factor = cast(lit(multiplier), DataType::Decimal256(11, 0));
    let rounded = cast(widened * factor, DataType::Decimal256(50, 0));
    cast_or_try(rounded, target, is_try)
}

// Java BigDecimal.toString switches to scientific notation below 1E-6,
// preserving the scale, including trailing zeros and the scale of zero.
pub(in crate::resolver) fn legacy_decimal_string(value: Expr, scale: i8) -> PlanResult<Expr> {
    let plain = cast(value, DataType::Utf8);
    let small = plain
        .clone()
        .like(lit("0.000000%"))
        .or(plain.clone().like(lit("-0.000000%")));
    let digits = regexp_replace(plain.clone(), lit(r"^-?0\.0*([0-9]+)$"), lit("$1"), None);
    let exponent = character_length(digits.clone()) - lit(i32::from(scale) + 1);
    let mantissa = regexp_replace(digits, lit(r"^([0-9])([0-9]+)$"), lit("$1.$2"), None);
    let sign = when(plain.clone().like(lit("-%")), lit("-")).otherwise(lit(""))?;
    let scientific = concat(vec![
        sign,
        mantissa,
        lit("E"),
        cast(exponent, DataType::Utf8),
    ]);
    Ok(when(small, scientific).otherwise(plain)?)
}

pub(in crate::resolver) fn integer_to_binary(value: Expr, from: &DataType) -> Expr {
    // Spark uses the source width and big-endian byte order.
    let width = lit(2 * from.primitive_width().unwrap_or_default() as i64);
    let hex = right(to_hex(value), width.clone());
    ScalarUDF::from(UnHex::new()).call(vec![lpad(vec![hex, width, lit("0")])])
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
                if function.func.inner().is::<FloatToDecimal>() =>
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
