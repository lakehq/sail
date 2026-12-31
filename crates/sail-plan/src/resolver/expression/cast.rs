// SPDX-License-Identifier: Apache-2.0

use std::ops::{Div, Mul};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Fields, IntervalUnit, TimeUnit};
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, expr, lit, try_cast};
use sail_common::spec;
use sail_common::utils::datetime::time_unit_to_multiplier;
use sail_common_datafusion::catalog::TableColumnStatus;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::plan::PlanService;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_common_datafusion::variant::{is_marked_variant_storage_type, is_variant_storage_field};
use sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use sail_function::scalar::conversion::float_to_decimal::FloatToDecimal;
use sail_function::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::interval::{
    CalendarInterval, DayTimeInterval, YearMonthInterval, YearMonthIntervalMonths,
};
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::{
    cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz,
};
use sail_function::scalar::r#struct::struct_rename::StructRename;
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
            let source_type = expr.get_type(schema)?;
            let renamed_type = build_rename_target_type(&source_type, &data_type);
            let expr = if renamed_type != source_type {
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
                let expr = cast_struct_positionally(expr, &source_type, &data_type, is_try);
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

        let spark_interval_metadata = match &cast_to_type {
            spec::DataType::Interval {
                interval_unit,
                start_field,
                end_field,
            } => spec::SparkIntervalMetadata::try_new(*interval_unit, *start_field, *end_field)?,
            _ => None,
        };
        let cast_to_type = self.resolve_data_type(&cast_to_type, state)?;
        let NamedExpr { expr, name, .. } =
            self.resolve_named_expression(expr, schema, state).await?;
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
        let expr = self.cast_resolved_expression(
            expr,
            cast_to_type,
            schema,
            is_try,
            self.config.ansi_mode,
            spark_interval_metadata,
        )?;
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

    /// Spark's view schema compensation uses ANSI CAST even in non-ANSI sessions.
    pub(in crate::resolver) fn cast_view_column(
        &self,
        expr: expr::Expr,
        column: &TableColumnStatus,
        schema: &DFSchemaRef,
    ) -> PlanResult<expr::Expr> {
        let source = expr.get_type(schema)?;
        if !can_compensate_view_type(&source, &column.data_type) {
            return Err(PlanError::analysis(format!(
                "View column {} has an incompatible schema change: cannot cast {source} to {}",
                column.name, column.data_type
            )));
        }
        // UC represents VARIANT using its marked Arrow storage struct.
        if is_marked_variant_storage_type(&column.data_type) {
            return Ok(ScalarUDF::new_from_impl(CastToVariant::new()).call(vec![expr]));
        }
        let interval = column
            .metadata
            .get(spec::SAIL_SPARK_INTERVAL_METADATA_KEY)
            .map(|value| spec::SparkIntervalMetadata::from_json(value))
            .transpose()?;
        // A catalog LTZ field has a UTC storage label, independent of the
        // creation zone used to interpret a local wall-clock value.
        let target = match &column.data_type {
            DataType::Timestamp(unit, Some(_)) => {
                DataType::Timestamp(*unit, Some(self.config.session_timezone_label()))
            }
            _ => column.data_type.clone(),
        };
        // A change between interval qualifiers needs a conversion even if the
        // Arrow types are identical. Discard smaller units towards zero.
        match (source, &target) {
            (DataType::Timestamp(TimeUnit::Microsecond, Some(_)), to) if to.is_decimal() => {
                let micros = cast(expr, DataType::Int64);
                return Ok(cast(decimal_seconds(micros), target));
            }
            (from, DataType::Timestamp(TimeUnit::Microsecond, Some(_))) if from.is_decimal() => {
                let micros = expr * lit(ScalarValue::Decimal128(Some(1_000_000), 7, 0));
                return Ok(cast(cast(micros, DataType::Int64), target));
            }
            (DataType::Timestamp(unit, Some(_)), to) if to.is_integer() => {
                // Spark floors epoch seconds, including instants just before 1970.
                let ticks = cast(expr, DataType::Int64);
                let scale = lit(time_unit_to_multiplier(&unit));
                let seconds = ticks.clone() / scale.clone();
                let correction = cast((ticks % scale).lt(lit(0_i64)), DataType::Int64);
                return Ok(cast(seconds - correction, target));
            }
            (
                DataType::Duration(TimeUnit::Microsecond),
                DataType::Duration(TimeUnit::Microsecond),
            ) => {
                let micros = cast(expr, DataType::Int64);
                let micros = match interval.map(|i| i.end_field()) {
                    Some(
                        unit @ (spec::IntervalFieldType::Day
                        | spec::IntervalFieldType::Hour
                        | spec::IntervalFieldType::Minute),
                    ) => {
                        let step = lit(day_time_field_to_microseconds(unit));
                        micros.clone() - micros % step
                    }
                    _ => micros,
                };
                return Ok(cast(micros, target));
            }
            (
                DataType::Interval(IntervalUnit::YearMonth),
                DataType::Interval(IntervalUnit::YearMonth),
            ) => {
                let months = ScalarUDF::from(YearMonthIntervalMonths::new()).call(vec![expr]);
                let months =
                    if interval.is_some_and(|i| i.end_field() == spec::IntervalFieldType::Year) {
                        months.clone() - months % lit(12_i32)
                    } else {
                        months
                    };
                return Ok(cast(months, target));
            }
            _ => {}
        }
        self.cast_resolved_expression(expr, target, schema, false, true, interval)
    }

    fn cast_resolved_expression(
        &self,
        expr: expr::Expr,
        cast_to_type: DataType,
        schema: &DFSchemaRef,
        is_try: bool,
        ansi_mode: bool,
        spark_interval_metadata: Option<spec::SparkIntervalMetadata>,
    ) -> PlanResult<expr::Expr> {
        let expr_field = expr.to_field(schema)?.1;
        let expr_type = expr_field.data_type().clone();
        let expr_is_variant = is_variant_storage_field(expr_field.as_ref());
        let override_string_cast = matches!(
            expr_type,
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
            (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, DataType::Int32, false)
                if !ansi_mode =>
            {
                ScalarUDF::new_from_impl(CastStringToInt32::new()).call(vec![expr])
            }
            (
                from,
                DataType::Duration(TimeUnit::Microsecond)
                | DataType::Interval(IntervalUnit::YearMonth),
                false,
            ) if from.is_decimal() => {
                // Scale before rounding. Reducing the decimal scale to zero rounds
                // halfway values away from zero, as Spark's IntervalUtils requires.
                let unit = spark_interval_metadata.map(|i| i.end_field());
                let (multiplier, storage) = match cast_to_type {
                    DataType::Duration(_) => (
                        day_time_field_to_microseconds(
                            unit.unwrap_or(spec::IntervalFieldType::Second),
                        ),
                        DataType::Int64,
                    ),
                    _ => (
                        if unit == Some(spec::IntervalFieldType::Year) {
                            12
                        } else {
                            1
                        },
                        DataType::Int32,
                    ),
                };
                let rounded = cast(expr * lit(multiplier), DataType::Decimal128(19, 0));
                cast(cast(rounded, storage), cast_to_type)
            }
            (from, DataType::Timestamp(time_unit, _) | DataType::Duration(time_unit), _)
                if from.is_numeric() =>
            {
                // Spark uses the interval end field as the unit of the numeric input.
                let multiplier = match (spark_interval_metadata, &cast_to_type) {
                    (Some(interval), DataType::Duration(_)) => {
                        day_time_field_to_microseconds(interval.end_field())
                    }
                    _ => time_unit_to_multiplier(&time_unit),
                };
                cast(expr.mul(lit(multiplier)), cast_to_type)
            }
            (from, DataType::Interval(IntervalUnit::YearMonth), false) if from.is_integer() => {
                // Arrow stores year-month intervals in months, even for INTERVAL YEAR.
                let value = cast(expr, DataType::Int32);
                let months = if spark_interval_metadata
                    .is_some_and(|i| i.end_field() == spec::IntervalFieldType::Year)
                {
                    value * lit(12_i32)
                } else {
                    value
                };
                cast(months, cast_to_type)
            }
            (DataType::Duration(TimeUnit::Microsecond), to, is_try)
                if to.is_integer() || to.is_decimal() =>
            {
                let unit = spark_interval_metadata_for_expression(&expr, schema)?
                    .map(|i| i.end_field())
                    .unwrap_or(spec::IntervalFieldType::Second);
                let micros = cast(expr, DataType::Int64);
                let value = if to.is_decimal() && unit == spec::IntervalFieldType::Second {
                    decimal_seconds(micros)
                } else {
                    micros / lit(day_time_field_to_microseconds(unit))
                };
                if is_try {
                    try_cast(value, to)
                } else {
                    cast(value, to)
                }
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
            (DataType::Interval(IntervalUnit::YearMonth), to, is_try)
                if to.is_integer() || to.is_decimal() =>
            {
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
            ) => ScalarUDF::new_from_impl(Date::new(is_try || !ansi_mode)).call(vec![expr]),
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Timestamp(TimeUnit::Microsecond, tz),
                is_try,
            ) => Arc::new(ScalarUDF::new_from_impl(Timestamp::try_new(
                tz.map(|_| Arc::clone(&self.config.session_timezone)),
                ansi_mode,
                is_try,
            )?))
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
                if needs_struct_field_rename(&from, &to)
                    || unique_struct_field_names(&to) != to =>
            {
                cast_struct_positionally(expr, &from, &to, is_try)
            }
            (DataType::Float32 | DataType::Float64, DataType::Decimal128(precision, scale), _) => {
                ScalarUDF::new_from_impl(FloatToDecimal::new(
                    precision,
                    scale,
                    is_try || !ansi_mode,
                ))
                .call(vec![expr])
            }
            (
                from,
                DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale),
                _,
            ) if from.is_numeric()
                && !ansi_mode
                && (is_try || decimal_cast_can_overflow(&from, precision, scale)) =>
            {
                try_cast(expr, cast_to_type)
            }
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Decimal128(..) | DataType::Decimal256(..),
                _,
            ) if !ansi_mode => try_cast(expr, cast_to_type),
            (_, to, true) => try_cast(expr, to),
            (_, to, _) => cast(expr, to),
        };
        Ok(expr)
    }
}

/// Spark uses ANSI casts for persistent view compensation. Arrow also accepts
/// physical reinterpretations such as dates as epoch days, which would silently
/// change the meaning of a column after a source schema change.
fn can_compensate_view_type(from: &DataType, to: &DataType) -> bool {
    use DataType::*;
    if from == to || *from == Null || to.is_string() || is_marked_variant_storage_type(from) {
        return true;
    }
    if is_marked_variant_storage_type(to) {
        return !matches!(from, Struct(_) | Map(..) | Interval(_) | Duration(_));
    }
    let numeric_interval = |t: &DataType| t.is_integer() || t.is_decimal();
    let compatible_field = |a: &Field, b: &Field| {
        if !b.is_nullable() && (a.is_nullable() || is_variant_storage_field(a)) {
            return false;
        }
        // Arrow casts nested children directly, without the Spark conversions
        // for time zones, units and variants used on top-level columns.
        let needs_conversion =
            |field: &Field| field.data_type().is_temporal() || is_variant_storage_field(field);
        // UC stores LTZ as UTC even when the query resolved it in another zone.
        if let (Timestamp(left, Some(_)), Timestamp(right, Some(_))) =
            (a.data_type(), b.data_type())
        {
            return left == right;
        }
        if needs_conversion(a) || needs_conversion(b) {
            return a.data_type() == b.data_type()
                && a.metadata().get(spec::SAIL_SPARK_INTERVAL_METADATA_KEY)
                    == b.metadata().get(spec::SAIL_SPARK_INTERVAL_METADATA_KEY);
        }
        can_compensate_view_type(a.data_type(), b.data_type())
    };
    match (from, to) {
        (Dictionary(_, value), _) => can_compensate_view_type(value, to),
        (_, Dictionary(_, value)) => can_compensate_view_type(from, value),
        (_, Boolean) => from.is_string() || from.is_numeric(),
        (_, Date32 | Date64) => from.is_string() || matches!(from, Date32 | Date64 | Timestamp(..)),
        (_, Timestamp(_, zone)) => {
            from.is_string()
                || matches!(
                    from,
                    Date32 | Date64 | Timestamp(..) | Time32(_) | Time64(_)
                )
                || (zone.is_some() && from.is_numeric())
        }
        (_, Time32(_) | Time64(_)) => {
            from.is_string() || matches!(from, Time32(_) | Time64(_) | Timestamp(..))
        }
        (_, Duration(_)) => {
            from.is_string() || numeric_interval(from) || matches!(from, Duration(_))
        }
        (_, Interval(IntervalUnit::YearMonth)) => from.is_string() || numeric_interval(from),
        (Duration(_) | Interval(IntervalUnit::YearMonth) | Time32(_) | Time64(_), _) => {
            numeric_interval(to)
        }
        _ if to.is_numeric() => {
            from.is_string() || from.is_numeric() || matches!(from, Boolean | Timestamp(_, Some(_)))
        }
        _ if to.is_binary() => from.is_string() || from.is_binary(),
        (Struct(a), Struct(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| compatible_field(a, b))
        }
        (Map(a, _), Map(b, _)) => can_compensate_view_type(a.data_type(), b.data_type()),
        (
            List(a) | LargeList(a) | FixedSizeList(a, _) | ListView(a) | LargeListView(a),
            List(b) | LargeList(b) | FixedSizeList(b, _) | ListView(b) | LargeListView(b),
        ) => compatible_field(a, b),
        _ => false,
    }
}

/// DataFusion's nested casts retrieve children by name, even when names repeat.
/// Use unique names during conversion, then restore the requested SQL names.
pub(in crate::resolver) fn cast_struct_positionally(
    expr: expr::Expr,
    from: &DataType,
    to: &DataType,
    is_try: bool,
) -> expr::Expr {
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
    } else if is_try {
        try_cast(renamed, target.clone())
    } else {
        cast(renamed, target.clone())
    };
    if &target != to {
        ScalarUDF::new_from_impl(StructRename::new(to.clone())).call(vec![converted])
    } else {
        converted
    }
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
fn build_rename_target_type(from: &DataType, to: &DataType) -> DataType {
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

// Keep fractional seconds exact, including values outside f64's integer range.
fn decimal_seconds(micros: expr::Expr) -> expr::Expr {
    cast(micros, DataType::Decimal128(19, 0)) * lit(ScalarValue::Decimal128(Some(1), 6, 6))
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
