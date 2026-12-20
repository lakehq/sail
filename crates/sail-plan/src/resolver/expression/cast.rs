// SPDX-License-Identifier: Apache-2.0

use std::ops::{Div, Mul};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Fields, IntervalUnit, TimeUnit};
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, expr, lit, try_cast, when};
use sail_common::spec;
use sail_common::utils::datetime::time_unit_to_multiplier;
use sail_common::utils::string::SPARK_WHITESPACE_OR_ISO_CONTROL_CHARACTERS;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::plan::PlanService;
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
use sail_function::scalar::datetime::time::{Time, time_precision_for_data_type};
use sail_function::scalar::datetime::timestamp::{NumericTimestampMode, Timestamp};
use sail_function::scalar::datetime::timestamp_cast::{
    ContainerTemporalCast, TimestampUnitDownscale,
};
use sail_function::scalar::datetime::timestamp_numeric::{
    TimeToNumeric, TimeToTimestamp, TimestampToNumeric,
};
use sail_function::scalar::string::btrim::BTrimFunc;
use sail_function::scalar::r#struct::struct_rename::StructRename;
use sail_function::scalar::variant::cast_to_variant::CastToVariant;
use sail_function::scalar::variant::variant_get::VariantGet;
use sail_logical_plan::session_timestamp::cast_timestamp_tz_and_unit;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::expression::predicate::spark_interval_metadata_for_expression;
use crate::resolver::state::PlanResolverState;

fn unit_rank(unit: TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

fn precision_for_timestamp_unit(unit: TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    }
}

fn is_decimal_data_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Decimal32(..)
            | DataType::Decimal64(..)
            | DataType::Decimal128(..)
            | DataType::Decimal256(..)
    )
}

fn is_numeric_or_decimal(dt: &DataType) -> bool {
    dt.is_numeric() || is_decimal_data_type(dt)
}

fn is_binary_like(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
    )
}

fn is_structural_container(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Struct(_)
            | DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::Map(_, _)
            | DataType::Union(_, _)
    )
}

fn cast_mismatch_err(from: &DataType, to: &DataType) -> PlanError {
    PlanError::analysis(format!(
        "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast {from} to {to}."
    ))
}

pub(crate) fn spark_trim_control_and_whitespace(expr: expr::Expr) -> expr::Expr {
    let mut trim_chars =
        String::with_capacity(SPARK_WHITESPACE_OR_ISO_CONTROL_CHARACTERS.len() + 1);
    trim_chars.push_str(SPARK_WHITESPACE_OR_ISO_CONTROL_CHARACTERS);
    if !trim_chars.contains('\x7f') {
        trim_chars.push('\x7f');
    }
    ScalarUDF::from(BTrimFunc::new()).call(vec![expr, lit(trim_chars)])
}

/// Lowers a string expression to `Int64` using Spark's legacy non-ANSI `UTF8String.toLong` rules:
/// trims ASCII whitespace/control characters (`<= 0x20` and `0x7f`) and truncates digit-only
/// fractional parts (`' 100.9 ' -> 100`, `'.' -> 0`), returning `NULL` on malformed strings or
/// `i64` overflow.
pub(crate) fn spark_legacy_string_to_int64_expr(str_expr: expr::Expr) -> PlanResult<expr::Expr> {
    let trimmed = spark_trim_control_and_whitespace(str_expr);
    let has_dot = datafusion::functions::expr_fn::strpos(trimmed.clone(), lit(".")).gt(lit(0_i32));
    let valid_decimal = datafusion::functions::regex::expr_fn::regexp_like(
        trimmed.clone(),
        lit(r"^[+-]?([0-9]+\.[0-9]*|\.[0-9]+|\.)$"),
        None,
    );
    let int_part =
        datafusion::functions::expr_fn::split_part(trimmed.clone(), lit("."), lit(1_i64));
    let decimal_i64 = when(
        int_part
            .clone()
            .eq(lit(""))
            .or(int_part.clone().eq(lit("+")))
            .or(int_part.clone().eq(lit("-"))),
        lit(0_i64),
    )
    .otherwise(try_cast(int_part, DataType::Int64))?;
    Ok(when(
        has_dot,
        when(valid_decimal, decimal_i64).otherwise(lit(ScalarValue::Int64(None)))?,
    )
    .otherwise(try_cast(trimmed, DataType::Int64))?)
}

fn validate_explicit_cast_types(
    from: &DataType,
    to: &DataType,
    ansi_mode: bool,
    is_try: bool,
) -> PlanResult<()> {
    let from = unwrap_dictionary_and_ree(from);
    let to = unwrap_dictionary_and_ree(to);
    if from == to || matches!(from, DataType::Null) || to.is_string() {
        return Ok(());
    }

    match (from, to) {
        (DataType::Struct(sf), DataType::Struct(tf)) if sf.len() == tf.len() => {
            for (s, t) in sf.iter().zip(tf.iter()) {
                validate_explicit_cast_types(s.data_type(), t.data_type(), ansi_mode, is_try)?;
            }
            return Ok(());
        }
        (
            DataType::List(s)
            | DataType::LargeList(s)
            | DataType::FixedSizeList(s, _)
            | DataType::ListView(s)
            | DataType::LargeListView(s),
            DataType::List(t)
            | DataType::LargeList(t)
            | DataType::FixedSizeList(t, _)
            | DataType::ListView(t)
            | DataType::LargeListView(t),
        ) => {
            return validate_explicit_cast_types(s.data_type(), t.data_type(), ansi_mode, is_try);
        }
        (DataType::Map(se, _), DataType::Map(te, _)) => {
            return validate_explicit_cast_types(se.data_type(), te.data_type(), ansi_mode, is_try);
        }
        (DataType::Union(sf, sm), DataType::Union(tf, tm)) if sm == tm && sf.len() == tf.len() => {
            for ((_, s), (_, t)) in sf.iter().zip(tf.iter()) {
                validate_explicit_cast_types(s.data_type(), t.data_type(), ansi_mode, is_try)?;
            }
            return Ok(());
        }
        _ => {}
    }

    let allow_legacy_bool = !ansi_mode || is_try;

    // TIMESTAMP_NTZ rejections (`Numeric <-> TIMESTAMP_NTZ`, etc.)
    if matches!(to, DataType::Timestamp(_, None))
        && (is_numeric_or_decimal(from)
            || matches!(
                from,
                DataType::Boolean | DataType::Interval(_) | DataType::Duration(_)
            )
            || is_binary_like(from)
            || is_structural_container(from))
    {
        return Err(cast_mismatch_err(from, to));
    }
    if matches!(from, DataType::Timestamp(_, None))
        && (is_numeric_or_decimal(to)
            || matches!(
                to,
                DataType::Boolean | DataType::Interval(_) | DataType::Duration(_)
            )
            || is_binary_like(to)
            || is_structural_container(to))
    {
        return Err(cast_mismatch_err(from, to));
    }

    // TIMESTAMP_LTZ rejections (`Boolean <-> TIMESTAMP_LTZ` is allowed when `!ansi_mode || is_try`)
    if matches!(to, DataType::Timestamp(_, Some(_)))
        && ((matches!(from, DataType::Boolean) && !allow_legacy_bool)
            || matches!(from, DataType::Interval(_) | DataType::Duration(_))
            || is_binary_like(from)
            || is_structural_container(from))
    {
        return Err(cast_mismatch_err(from, to));
    }
    if matches!(from, DataType::Timestamp(_, Some(_)))
        && ((matches!(to, DataType::Boolean) && !allow_legacy_bool)
            || matches!(to, DataType::Interval(_) | DataType::Duration(_))
            || is_binary_like(to)
            || is_structural_container(to))
    {
        return Err(cast_mismatch_err(from, to));
    }

    // TIME rejections (`Numeric -> TIME`, `TIME -> Float*`, `DATE <-> TIME`, etc.)
    if matches!(to, DataType::Time32(_) | DataType::Time64(_))
        && !from.is_string()
        && !matches!(
            from,
            DataType::Time32(_) | DataType::Time64(_) | DataType::Timestamp(_, _)
        )
    {
        return Err(cast_mismatch_err(from, to));
    }
    if matches!(from, DataType::Time32(_) | DataType::Time64(_))
        && !to.is_integer()
        && !is_decimal_data_type(to)
        && !matches!(
            to,
            DataType::Time32(_) | DataType::Time64(_) | DataType::Timestamp(_, _)
        )
    {
        return Err(cast_mismatch_err(from, to));
    }

    // DATE rejections: preserve Sail's `Int8/16/32 | UInt8/16 -> Date32` and `Date32 -> Int32/Int64`
    // explicit-cast supersets, plus `DATE -> BOOLEAN` (`NULL`) when `!ansi_mode || is_try`.
    if matches!(to, DataType::Date32 | DataType::Date64) {
        let allowed_to_date = from.is_string()
            || matches!(
                from,
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
            )
            || (matches!(to, DataType::Date32)
                && matches!(
                    from,
                    DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::UInt8
                        | DataType::UInt16
                ));
        if !allowed_to_date {
            return Err(cast_mismatch_err(from, to));
        }
    }
    if matches!(from, DataType::Date32 | DataType::Date64) {
        let allowed_from_date = matches!(
            to,
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
        ) || (matches!(to, DataType::Boolean) && allow_legacy_bool)
            || (matches!(from, DataType::Date32)
                && matches!(to, DataType::Int32 | DataType::Int64));
        if !allowed_from_date {
            return Err(cast_mismatch_err(from, to));
        }
    }

    Ok(())
}

fn leaf_requires_sail_temporal_cast(src: &DataType, tgt: &DataType) -> bool {
    if src == tgt || matches!(src, DataType::Null) {
        return false;
    }
    match (src, tgt) {
        (DataType::Timestamp(_, _), DataType::Timestamp(_, _)) => true,
        (DataType::Timestamp(_, _), DataType::Date32 | DataType::Date64) => true,
        (DataType::Date64, DataType::Date32) => true,
        (DataType::Date32, DataType::Timestamp(u, tz)) => {
            tz.is_some() || *u != TimeUnit::Microsecond
        }
        (DataType::Date64, DataType::Timestamp(_, _)) => true,
        (s, DataType::Time32(_) | DataType::Time64(_))
            if s.is_string()
                || matches!(
                    s,
                    DataType::Time32(_) | DataType::Time64(_) | DataType::Timestamp(_, _)
                ) =>
        {
            true
        }
        (DataType::Time32(_) | DataType::Time64(_), DataType::Timestamp(_, _)) => true,
        (DataType::Time32(_) | DataType::Time64(_), t)
            if t.is_integer() || is_decimal_data_type(t) =>
        {
            true
        }
        (s, DataType::Timestamp(_, Some(_))) if is_numeric_or_decimal(s) => true,
        (DataType::Timestamp(_, Some(_)), t) if is_numeric_or_decimal(t) => true,
        (
            DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Duration(_)
            | DataType::Interval(_),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) => true,
        (s, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
            if is_structural_container(s) =>
        {
            true
        }
        (
            s,
            DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Interval(_)
            | DataType::Duration(_),
        ) if s.is_string() => true,
        (DataType::Boolean, DataType::Timestamp(_, Some(_))) => true,
        (
            DataType::Timestamp(_, Some(_)) | DataType::Date32 | DataType::Date64,
            DataType::Boolean,
        ) => true,
        _ => false,
    }
}

fn container_requires_explicit_temporal_cast(src: &DataType, tgt: &DataType) -> bool {
    if src == tgt || matches!(src, DataType::Null) {
        return false;
    }
    if let DataType::Dictionary(_, inner_src) = src {
        return container_requires_explicit_temporal_cast(inner_src, tgt);
    }
    if let DataType::RunEndEncoded(_, inner_src) = src {
        return container_requires_explicit_temporal_cast(inner_src.data_type(), tgt);
    }
    if let DataType::Dictionary(_, inner_tgt) = tgt {
        return container_requires_explicit_temporal_cast(src, inner_tgt);
    }
    if let DataType::RunEndEncoded(_, inner_tgt) = tgt {
        return container_requires_explicit_temporal_cast(src, inner_tgt.data_type());
    }
    if !is_structural_container(src) && !is_structural_container(tgt) {
        return leaf_requires_sail_temporal_cast(src, tgt);
    }
    match (src, tgt) {
        (DataType::Struct(sf), DataType::Struct(tf)) if sf.len() == tf.len() => sf
            .iter()
            .zip(tf.iter())
            .any(|(s, t)| container_requires_explicit_temporal_cast(s.data_type(), t.data_type())),
        (
            DataType::List(s)
            | DataType::LargeList(s)
            | DataType::FixedSizeList(s, _)
            | DataType::ListView(s)
            | DataType::LargeListView(s),
            DataType::List(t)
            | DataType::LargeList(t)
            | DataType::FixedSizeList(t, _)
            | DataType::ListView(t)
            | DataType::LargeListView(t),
        ) => container_requires_explicit_temporal_cast(s.data_type(), t.data_type()),
        (DataType::Map(se, _), DataType::Map(te, _)) => {
            container_requires_explicit_temporal_cast(se.data_type(), te.data_type())
        }
        (DataType::Union(sf, sm), DataType::Union(tf, tm)) if sm == tm && sf.len() == tf.len() => {
            sf.iter().zip(tf.iter()).any(|((_, s), (_, t))| {
                container_requires_explicit_temporal_cast(s.data_type(), t.data_type())
            })
        }
        (_, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => true,
        _ => false,
    }
}

fn wrap_encoded_target(
    out_expr: expr::Expr,
    raw_to: &DataType,
    cast_to_type: &DataType,
    is_try: bool,
) -> expr::Expr {
    if raw_to != cast_to_type {
        if is_try {
            try_cast(out_expr, cast_to_type.clone())
        } else {
            cast(out_expr, cast_to_type.clone())
        }
    } else {
        out_expr
    }
}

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
        let resolved_cast_to_type = target.data_type().clone();
        let NamedExpr { expr, name, .. } =
            self.resolve_named_expression(expr, schema, state).await?;
        let name = if need_rename_cast(naming, &expr) {
            let service = self.ctx.extension::<PlanService>()?;
            let data_type_string = service
                .plan_formatter()
                .data_type_to_simple_string(&resolved_cast_to_type)?;
            vec![format!(
                "{}CAST({} AS {})",
                if is_try { "TRY_" } else { "" },
                name.one()?,
                data_type_string.to_ascii_uppercase()
            )]
        } else {
            name
        };
        let expr = self.resolve_resolved_cast(
            expr,
            target.with_name("cast"),
            day_time_interval_field,
            spark_interval_metadata,
            is_try,
            schema,
        )?;
        Ok(match spark_interval_metadata {
            Some(metadata) => NamedExpr::new(name, expr).with_metadata(vec![(
                spec::SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                metadata.to_json()?,
            )]),
            None => NamedExpr::new(name, expr),
        })
    }

    pub(crate) fn resolve_resolved_cast(
        &self,
        expr: expr::Expr,
        target_field: Field,
        day_time_interval_field: Option<spec::IntervalFieldType>,
        spark_interval_metadata: Option<spec::SparkIntervalMetadata>,
        is_try: bool,
        schema: &DFSchemaRef,
    ) -> PlanResult<expr::Expr> {
        let cast_to_type = target_field.data_type().clone();
        let expr_field = expr.to_field(schema)?.1;
        let expr_type = expr_field.data_type().clone();
        let expr_is_variant = is_variant_storage_field(expr_field.as_ref());

        if !expr_is_variant {
            validate_explicit_cast_types(&expr_type, &cast_to_type, self.config.ansi_mode, is_try)?;
        }

        let raw_from = unwrap_dictionary_and_ree(&expr_type).clone();
        let raw_to = unwrap_dictionary_and_ree(&cast_to_type).clone();
        let override_string_cast = matches!(
            &raw_from,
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
                | DataType::Union(_, _)
        );

        let expr = match (&raw_from, &raw_to, is_try) {
            (_, _, is_try) if expr_is_variant => {
                let service = self.ctx.extension::<PlanService>()?;
                let data_type_string = service
                    .plan_formatter()
                    .data_type_to_simple_string(&cast_to_type)?;
                ScalarUDF::new_from_impl(VariantGet::new(
                    is_try,
                    Arc::clone(&self.config.session_timezone),
                ))
                .call(vec![expr, lit("$"), lit(data_type_string)])
            }
            (_, DataType::Utf8, _) if override_string_cast => wrap_encoded_target(
                ScalarUDF::new_from_impl(
                    ToUtf8::new().with_timezone(Some(Arc::clone(&self.config.session_timezone))),
                )
                .call(spark_string_cast_arguments(expr, schema)?),
                &raw_to,
                &cast_to_type,
                is_try,
            ),
            (_, DataType::LargeUtf8, _) if override_string_cast => wrap_encoded_target(
                ScalarUDF::new_from_impl(
                    ToLargeUtf8::new()
                        .with_timezone(Some(Arc::clone(&self.config.session_timezone))),
                )
                .call(spark_string_cast_arguments(expr, schema)?),
                &raw_to,
                &cast_to_type,
                is_try,
            ),
            (_, DataType::Utf8View, _) if override_string_cast => wrap_encoded_target(
                ScalarUDF::new_from_impl(
                    ToUtf8View::new()
                        .with_timezone(Some(Arc::clone(&self.config.session_timezone))),
                )
                .call(spark_string_cast_arguments(expr, schema)?),
                &raw_to,
                &cast_to_type,
                is_try,
            ),
            (_, _, is_try)
                if (is_structural_container(&raw_from) || is_structural_container(&raw_to))
                    && !raw_to.is_string()
                    && container_requires_explicit_temporal_cast(&expr_type, &cast_to_type) =>
            {
                ScalarUDF::from(ContainerTemporalCast::new(
                    Arc::new(target_field),
                    Some(Arc::clone(&self.config.session_timezone)),
                    self.config.ansi_mode,
                    is_try,
                    is_try,
                ))
                .call(vec![expr])
            }
            (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2), is_try) => {
                let converted = match (tz1.is_some(), tz2.is_some()) {
                    (false, true) => {
                        if unit_rank(*u1) < unit_rank(*u2) {
                            ScalarUDF::from(
                                Timestamp::try_new(
                                    Some(Arc::clone(&self.config.session_timezone)),
                                    self.config.ansi_mode,
                                    is_try,
                                )?
                                .with_is_ltz(true)
                                .with_target_unit(*u2)
                                .with_null_on_overflow(is_try),
                            )
                            .call(vec![expr])
                        } else {
                            cast_timestamp_tz_and_unit(
                                expr,
                                *u1,
                                *u2,
                                true,
                                &self.config.session_timezone,
                                is_try,
                            )
                        }
                    }
                    (true, false) => {
                        if unit_rank(*u1) < unit_rank(*u2) {
                            ScalarUDF::from(
                                Timestamp::try_new(
                                    Some(Arc::clone(&self.config.session_timezone)),
                                    self.config.ansi_mode,
                                    is_try,
                                )?
                                .with_is_ltz(false)
                                .with_target_unit(*u2)
                                .with_null_on_overflow(is_try),
                            )
                            .call(vec![expr])
                        } else {
                            cast_timestamp_tz_and_unit(
                                expr,
                                *u1,
                                *u2,
                                false,
                                &self.config.session_timezone,
                                is_try,
                            )
                        }
                    }
                    (true, true) => {
                        if u1 == u2 {
                            let canonical = DataType::Timestamp(*u2, Some(Arc::from("UTC")));
                            if expr_type == canonical {
                                expr
                            } else {
                                cast(expr, canonical)
                            }
                        } else if unit_rank(*u1) > unit_rank(*u2) {
                            ScalarUDF::from(TimestampUnitDownscale::new(*u2, true)).call(vec![expr])
                        } else {
                            ScalarUDF::from(
                                Timestamp::try_new(
                                    Some(Arc::clone(&self.config.session_timezone)),
                                    self.config.ansi_mode,
                                    is_try,
                                )?
                                .with_is_ltz(true)
                                .with_target_unit(*u2)
                                .with_null_on_overflow(is_try),
                            )
                            .call(vec![expr])
                        }
                    }
                    (false, false) => {
                        if u1 == u2 {
                            let canonical = DataType::Timestamp(*u2, None);
                            if expr_type == canonical {
                                expr
                            } else {
                                cast(expr, canonical)
                            }
                        } else if unit_rank(*u1) > unit_rank(*u2) {
                            ScalarUDF::from(TimestampUnitDownscale::new(*u2, false))
                                .call(vec![expr])
                        } else {
                            ScalarUDF::from(
                                Timestamp::try_new(
                                    Some(Arc::clone(&self.config.session_timezone)),
                                    self.config.ansi_mode,
                                    is_try,
                                )?
                                .with_is_ltz(false)
                                .with_target_unit(*u2)
                                .with_null_on_overflow(is_try),
                            )
                            .call(vec![expr])
                        }
                    }
                };
                wrap_encoded_target(converted, &raw_to, &cast_to_type, is_try)
            }
            // Preserve `Date32 -> Timestamp(Microsecond, None)` as Arrow `Expr::Cast`
            // (proleptic `days * 86_400_000_000`).
            (DataType::Date32, DataType::Timestamp(TimeUnit::Microsecond, None), is_try) => {
                if is_try {
                    try_cast(expr, cast_to_type.clone())
                } else {
                    cast(expr, cast_to_type.clone())
                }
            }
            (DataType::Date32 | DataType::Date64, DataType::Timestamp(to_unit, tz), is_try) => {
                let converted = ScalarUDF::from(
                    Timestamp::try_new(
                        Some(Arc::clone(&self.config.session_timezone)),
                        self.config.ansi_mode,
                        is_try,
                    )?
                    .with_is_ltz(tz.is_some())
                    .with_target_unit(*to_unit)
                    .with_null_on_overflow(is_try),
                )
                .call(vec![expr]);
                wrap_encoded_target(converted, &raw_to, &cast_to_type, is_try)
            }
            (
                DataType::Timestamp(_, _) | DataType::Date64,
                DataType::Date32 | DataType::Date64,
                is_try,
            ) => {
                let d32 = ScalarUDF::from(Date::from_parts(
                    is_try,
                    Some(Arc::clone(&self.config.session_timezone)),
                    self.config.ansi_mode,
                    false,
                    is_try,
                ))
                .call(vec![expr]);
                let converted = if raw_to == DataType::Date64 {
                    cast(d32, DataType::Date64)
                } else {
                    d32
                };
                wrap_encoded_target(converted, &raw_to, &cast_to_type, is_try)
            }
            (DataType::Boolean, DataType::Timestamp(to_unit, Some(_)), is_try)
                if !self.config.ansi_mode || is_try =>
            {
                let unpacked = if raw_from == expr_type {
                    expr
                } else {
                    cast(expr, DataType::Boolean)
                };
                // Per `Cast.scala:886-887` (`if (b) 1L else 0L`), `true` maps to `1` microsecond
                // after the UTC epoch (`1970-01-01 00:00:00.000001Z`), `false` to `0`.
                let micros = cast(
                    cast(unpacked, DataType::Int64),
                    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                );
                let converted = match to_unit {
                    TimeUnit::Microsecond => micros,
                    TimeUnit::Nanosecond => cast(
                        micros,
                        DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
                    ),
                    TimeUnit::Second | TimeUnit::Millisecond => {
                        ScalarUDF::from(TimestampUnitDownscale::new(*to_unit, true))
                            .call(vec![micros])
                    }
                };
                wrap_encoded_target(converted, &raw_to, &cast_to_type, is_try)
            }
            (DataType::Timestamp(_, Some(_)), DataType::Boolean, is_try)
                if !self.config.ansi_mode || is_try =>
            {
                let unpacked = if raw_from == expr_type {
                    expr
                } else {
                    cast(expr, raw_from.clone())
                };
                let converted = cast(unpacked, DataType::Int64).not_eq(lit(0_i64));
                wrap_encoded_target(converted, &raw_to, &cast_to_type, is_try)
            }
            (DataType::Date32 | DataType::Date64, DataType::Boolean, is_try)
                if !self.config.ansi_mode || is_try =>
            {
                // Per `Cast.scala:856-857`, casting `DATE` to `BOOLEAN` returns `Boolean` `NULL`.
                let null_bool = lit(ScalarValue::Boolean(None));
                let converted = when(expr.is_null(), null_bool.clone()).otherwise(null_bool)?;
                wrap_encoded_target(converted, &raw_to, &cast_to_type, is_try)
            }
            (from, DataType::Timestamp(to_unit, Some(_)), is_try)
                if is_numeric_or_decimal(from) =>
            {
                let numeric_mode = if is_try {
                    NumericTimestampMode::TryCast
                } else if self.config.ansi_mode {
                    NumericTimestampMode::Ansi
                } else {
                    NumericTimestampMode::Legacy
                };
                let converted = ScalarUDF::from(
                    Timestamp::try_new(
                        Some(Arc::clone(&self.config.session_timezone)),
                        self.config.ansi_mode,
                        is_try,
                    )?
                    .with_is_ltz(true)
                    .with_target_unit(*to_unit)
                    .with_numeric_mode(numeric_mode)
                    .with_null_on_overflow(is_try),
                )
                .call(vec![expr]);
                wrap_encoded_target(converted, &raw_to, &cast_to_type, is_try)
            }
            (DataType::Timestamp(_, Some(_)), to, is_try) if is_numeric_or_decimal(to) => {
                let converted = ScalarUDF::from(TimestampToNumeric::new(
                    to.clone(),
                    self.config.ansi_mode,
                    is_try,
                ))
                .call(vec![expr]);
                wrap_encoded_target(converted, &raw_to, &cast_to_type, is_try)
            }
            (
                DataType::Time32(_) | DataType::Time64(_),
                DataType::Timestamp(to_unit, tz),
                is_try,
            ) => {
                let precision = precision_for_timestamp_unit(*to_unit);
                let converted = ScalarUDF::from(TimeToTimestamp::new(
                    Some(Arc::clone(&self.config.session_timezone)),
                    tz.is_some(),
                    precision,
                    is_try,
                ))
                .call(vec![expr]);
                wrap_encoded_target(converted, &raw_to, &cast_to_type, is_try)
            }
            (DataType::Time32(_) | DataType::Time64(_), to, is_try)
                if to.is_integer() || is_decimal_data_type(to) =>
            {
                let converted = ScalarUDF::from(TimeToNumeric::new(
                    to.clone(),
                    self.config.ansi_mode,
                    is_try,
                ))
                .call(vec![expr]);
                wrap_encoded_target(converted, &raw_to, &cast_to_type, is_try)
            }
            (from, DataType::Time32(_) | DataType::Time64(_), is_try)
                if from.is_string()
                    || matches!(
                        from,
                        DataType::Time32(_) | DataType::Time64(_) | DataType::Timestamp(_, _)
                    ) =>
            {
                let precision = time_precision_for_data_type(&raw_to).unwrap_or(6);
                let converted = ScalarUDF::from(Time::new_cast(
                    self.config.ansi_mode,
                    Some(Arc::clone(&self.config.session_timezone)),
                    precision,
                    is_try,
                ))
                .call(vec![expr]);
                wrap_encoded_target(converted, &raw_to, &cast_to_type, is_try)
            }
            (from, DataType::Int32, false) if from.is_string() && !self.config.ansi_mode => {
                let str_expr = if raw_from != expr_type {
                    cast(expr, DataType::Utf8)
                } else {
                    expr
                };
                wrap_encoded_target(
                    ScalarUDF::new_from_impl(CastStringToInt32::new()).call(vec![str_expr]),
                    &raw_to,
                    &cast_to_type,
                    false,
                )
            }
            (from, DataType::Duration(time_unit), is_try) if from.is_numeric() => {
                let multiplier = match day_time_interval_field {
                    Some(field) => day_time_field_to_microseconds(field),
                    None => time_unit_to_multiplier(time_unit),
                };
                let scaled = expr.mul(lit(multiplier));
                if is_try {
                    try_cast(scaled, cast_to_type.clone())
                } else {
                    cast(scaled, cast_to_type.clone())
                }
            }
            (DataType::Duration(time_unit), to, _) if to.is_numeric() => cast(
                lit(1.0)
                    .div(lit(time_unit_to_multiplier(time_unit)))
                    .mul(cast(expr, DataType::Int64)),
                cast_to_type.clone(),
            ),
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
                    try_cast(value, cast_to_type.clone())
                } else {
                    cast(value, cast_to_type.clone())
                }
            }
            (from, DataType::Interval(IntervalUnit::YearMonth), is_try) if from.is_string() => {
                wrap_encoded_target(
                    ScalarUDF::new_from_impl(YearMonthInterval::new(
                        spark_interval_metadata,
                        is_try,
                    ))
                    .call(vec![expr]),
                    &raw_to,
                    &cast_to_type,
                    is_try,
                )
            }
            (from, DataType::Duration(TimeUnit::Microsecond), is_try) if from.is_string() => {
                wrap_encoded_target(
                    ScalarUDF::new_from_impl(DayTimeInterval::new(spark_interval_metadata, is_try))
                        .call(vec![expr]),
                    &raw_to,
                    &cast_to_type,
                    is_try,
                )
            }
            (from, DataType::Interval(IntervalUnit::MonthDayNano), is_try) if from.is_string() => {
                wrap_encoded_target(
                    ScalarUDF::new_from_impl(CalendarInterval::new(
                        spark_interval_metadata,
                        is_try || !self.config.ansi_mode,
                    ))
                    .call(vec![expr]),
                    &raw_to,
                    &cast_to_type,
                    is_try,
                )
            }
            (from, DataType::Date32 | DataType::Date64, is_try) if from.is_string() => {
                let d32 = ScalarUDF::new_from_impl(Date::from_parts(
                    is_try,
                    Some(Arc::clone(&self.config.session_timezone)),
                    self.config.ansi_mode,
                    false,
                    is_try,
                ))
                .call(vec![expr]);
                let converted = if raw_to == DataType::Date64 {
                    cast(d32, DataType::Date64)
                } else {
                    d32
                };
                wrap_encoded_target(converted, &raw_to, &cast_to_type, is_try)
            }
            (from, DataType::Timestamp(to_unit, tz), is_try) if from.is_string() => {
                let converted = Arc::new(ScalarUDF::new_from_impl(
                    Timestamp::try_new(
                        Some(Arc::clone(&self.config.session_timezone)),
                        self.config.ansi_mode,
                        is_try,
                    )?
                    .with_is_ltz(tz.is_some())
                    .with_target_unit(*to_unit)
                    .with_null_on_overflow(is_try),
                ))
                .call(vec![expr]);
                wrap_encoded_target(converted, &raw_to, &cast_to_type, is_try)
            }
            (_, _, is_try)
                if needs_struct_field_rename(&expr_type, &cast_to_type)
                    || unique_struct_field_names(&cast_to_type) != cast_to_type =>
            {
                cast_struct_positionally(expr, &expr_type, &cast_to_type, is_try)
            }
            (
                DataType::Float16 | DataType::Float32 | DataType::Float64,
                DataType::Decimal128(precision, scale),
                is_try,
            ) => {
                let flt_expr = if raw_from == DataType::Float16 || raw_from != expr_type {
                    cast(
                        expr,
                        if raw_from == DataType::Float64 {
                            DataType::Float64
                        } else {
                            DataType::Float32
                        },
                    )
                } else {
                    expr
                };
                wrap_encoded_target(
                    ScalarUDF::new_from_impl(FloatToDecimal::new(
                        *precision,
                        *scale,
                        is_try || !self.config.ansi_mode,
                    ))
                    .call(vec![flt_expr]),
                    &raw_to,
                    &cast_to_type,
                    is_try,
                )
            }
            (
                from,
                DataType::Decimal32(precision, scale)
                | DataType::Decimal64(precision, scale)
                | DataType::Decimal128(precision, scale)
                | DataType::Decimal256(precision, scale),
                is_try,
            ) if is_numeric_or_decimal(from)
                && !self.config.ansi_mode
                && (is_try || decimal_cast_can_overflow(from, *precision, *scale)) =>
            {
                try_cast(expr, cast_to_type.clone())
            }
            (
                from,
                DataType::Decimal32(..)
                | DataType::Decimal64(..)
                | DataType::Decimal128(..)
                | DataType::Decimal256(..),
                _,
            ) if from.is_string() && !self.config.ansi_mode => try_cast(expr, cast_to_type.clone()),
            (_, _, true) => try_cast(expr, cast_to_type.clone()),
            (_, _, false) => cast(expr, cast_to_type.clone()),
        };

        Ok(match spark_interval_metadata {
            Some(metadata) => {
                let metadata = metadata.to_json()?;
                // Nested expressions consume the Expr without its NamedExpr metadata.
                // Keep the target qualifier on the cast field as well as the projection.
                let field = expr.to_field(schema)?.1;
                let mut field_metadata = field.metadata().clone();
                field_metadata.insert(spec::SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(), metadata);
                let field = Arc::new(field.as_ref().clone().with_metadata(field_metadata));
                match expr {
                    expr::Expr::Cast(cast) => {
                        expr::Expr::Cast(expr::Cast::new_from_field(cast.expr, field))
                    }
                    expr::Expr::TryCast(cast) => {
                        expr::Expr::TryCast(expr::TryCast::new_from_field(cast.expr, field))
                    }
                    expr => expr::Expr::Cast(expr::Cast::new_from_field(Box::new(expr), field)),
                }
            }
            None => expr,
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
        DataType::ListView(field) => DataType::ListView(nested(field)),
        DataType::LargeListView(field) => DataType::LargeListView(nested(field)),
        DataType::Map(field, sorted) => DataType::Map(nested(field), *sorted),
        _ => data_type.clone(),
    }
}

fn decimal_cast_can_overflow(from: &DataType, precision: u8, scale: i8) -> bool {
    let integer_digits = i16::from(precision) - i16::from(scale);
    match from {
        DataType::Decimal32(from_precision, from_scale)
        | DataType::Decimal64(from_precision, from_scale)
        | DataType::Decimal128(from_precision, from_scale)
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
/// (possibly nested in a List/LargeList/FixedSizeList/ListView/LargeListView/Map) whose field names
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
        | (DataType::LargeList(a), DataType::LargeList(b))
        | (DataType::ListView(a), DataType::ListView(b))
        | (DataType::LargeListView(a), DataType::LargeListView(b)) => {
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
        (DataType::ListView(src), DataType::ListView(tgt)) => DataType::ListView(Arc::new(
            Field::new(
                tgt.name(),
                build_rename_target_type(src.data_type(), tgt.data_type()),
                src.is_nullable(),
            )
            .with_metadata(src.metadata().clone()),
        )),
        (DataType::LargeListView(src), DataType::LargeListView(tgt)) => {
            DataType::LargeListView(Arc::new(
                Field::new(
                    tgt.name(),
                    build_rename_target_type(src.data_type(), tgt.data_type()),
                    src.is_nullable(),
                )
                .with_metadata(src.metadata().clone()),
            ))
        }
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

fn day_time_field_to_microseconds(field: spec::IntervalFieldType) -> i64 {
    match field {
        spec::IntervalFieldType::Day => 86_400_000_000,
        spec::IntervalFieldType::Hour => 3_600_000_000,
        spec::IntervalFieldType::Minute => 60_000_000,
        // Second, or Year/Month (shouldn't appear for DayTime intervals)
        _ => 1_000_000,
    }
}

fn is_cast_wrapper_udf(function: &expr::ScalarFunction) -> bool {
    let inner = function.func.inner();
    if inner.is::<FloatToDecimal>()
        || inner.is::<CastStringToInt32>()
        || inner.is::<CastToVariant>()
        || inner.is::<VariantGet>()
        || inner.is::<ToUtf8>()
        || inner.is::<ToLargeUtf8>()
        || inner.is::<ToUtf8View>()
        || inner.is::<Date>()
        || inner.is::<Timestamp>()
        || inner.is::<TimestampUnitDownscale>()
        || inner.is::<ContainerTemporalCast>()
        || inner.is::<TimestampToNumeric>()
        || inner.is::<TimeToNumeric>()
        || inner.is::<TimeToTimestamp>()
        || inner.is::<YearMonthInterval>()
        || inner.is::<DayTimeInterval>()
        || inner.is::<CalendarInterval>()
        || inner.is::<StructRename>()
    {
        return true;
    }
    if let Some(time) = inner.downcast_ref::<Time>() {
        return time.is_cast();
    }
    if let Some(conv) = inner.downcast_ref::<ConvertTz>() {
        return matches!(conv.mode(), ConvertTzMode::Cast | ConvertTzMode::TryCast);
    }
    false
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
            expr::Expr::ScalarFunction(function) if is_cast_wrapper_udf(function) => function
                .args
                .first()
                .is_none_or(|x| need_rename_cast(naming, x)),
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
