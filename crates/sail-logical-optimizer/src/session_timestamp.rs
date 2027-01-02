// SPDX-License-Identifier: Apache-2.0

//! Spark's casts between TIMESTAMP_NTZ and TIMESTAMP, which use the session time zone.

use std::borrow::Cow;
use std::cell::OnceCell;
use std::sync::Arc;

use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::{DataType, FieldRef, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::optimizer::simplify_expressions::{ExprSimplifier, SimplifyContext};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, Result, ScalarValue};
use datafusion_expr::expr::{Cast, InList, TryCast};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::utils::merge_schema;
use datafusion_expr::{
    BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator, ScalarUDF, Volatility, cast, lit,
};
use sail_common::datetime::calendar::unit_rank;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::array::container_walk::{
    StructMatchMode, allows_arrow_positional_struct_fallback, is_cross_shell_list_pair,
    validate_nested_cast_nullability,
};
use sail_common_datafusion::data_type::{
    has_aligned_field_names, list_element_field, logical_values_nullable, unwrap_dictionary_and_ree,
};
use sail_common_datafusion::metadata::{
    data_type_contains_time, effective_cast_target_field, is_type_only_cast_field,
};
use sail_common_datafusion::session::time_zone::{effective_query_start, session_time_zone};
use sail_common_datafusion::time_truncate::truncate_time_expr_if_needed;
use sail_common_datafusion::utils::datetime::arrow_timezone_label;
use sail_function::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use sail_function::scalar::datetime::convert_tz::ConvertTz;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::cast_timestamp_ltz_to_time;

/// Converts the casts of TIMESTAMP_NTZ to TIMESTAMP, which type coercion adds, like Spark.
///
/// A comparison with a constant uses the constant's wall-clock time in the time zone of the cast
/// when that time casts back to the constant, like Spark's `UnwrapCastInBinaryComparison`, and
/// stays a plain column comparison that Parquet can prune with. DataFusion would instead unwrap the
/// cast by reading the constant's UTC epoch as a wall-clock time.
///
/// Other casts to the session time zone convert like Spark, which moves a wall-clock time in a DST
/// gap forward and resolves one in an overlap to the earlier offset. Arrow's cast fails for them,
/// and the optimizer would unwrap it by reading the constant's UTC epoch as a wall-clock time,
/// whereas the optimizer unwraps the conversion like Spark when a comparison forms later. A fixed
/// offset converts too, since Arrow's cast panics near the ends of Chrono's range.
pub(crate) fn convert_session_timestamp_casts(
    plan: LogicalPlan,
    config: &ConfigOptions,
) -> Result<LogicalPlan> {
    let session_tz = match session_time_zone(config) {
        Some(session_timezone) => {
            let spark_tz = SparkTimeZone::parse(session_timezone)
                .map_err(|e| datafusion_common::DataFusionError::Configuration(e.to_string()))?;
            let timezone = arrow_timezone_label(session_timezone);
            Some(SessionTz {
                session_timezone,
                spark_tz,
                timezone,
                converts: !spark_tz.is_fixed_zero_offset(),
            })
        }
        None => None,
    };
    let rewriter = Rewriter {
        session_tz,
        config,
        simplifier: OnceCell::new(),
    };
    plan.transform_up_with_subqueries(|plan| {
        if !has_timestamp_cast(&plan)? {
            return Ok(Transformed::no(plan));
        }
        let schema = match &plan {
            LogicalPlan::TableScan(scan) => {
                DFSchema::try_from_qualified_schema(scan.table_name.clone(), &scan.source.schema())?
            }
            _ => merge_schema(&plan.inputs()),
        };
        let name_preserver = NamePreserver::new(&plan);
        let rewrite = |expr: Expr| {
            let name = name_preserver.save(&expr);
            expr.transform_down(|expr| rewriter.rewrite(expr, &schema))
                .map(|expr| expr.update_data(|expr| name.restore(expr)))
        };
        plan.map_expressions(|expr| {
            // Like type coercion, preserve the names of grouping set members, not of the grouping
            // set itself, which is no longer recognized as a grouping set once aliased.
            if let Expr::GroupingSet(_) = &expr {
                expr.map_children(rewrite)
            } else {
                rewrite(expr)
            }
        })
    })
    .map(|transformed| transformed.data)
}

struct SessionTz<'a> {
    session_timezone: &'a str,
    spark_tz: SparkTimeZone,
    timezone: Cow<'a, str>,
    /// Whether casts to the session time zone convert, which they need for DST gaps and overlaps,
    /// and for a fixed offset near the ends of Chrono's range, where Arrow's cast panics.
    converts: bool,
}

struct Rewriter<'a> {
    session_tz: Option<SessionTz<'a>>,
    config: &'a ConfigOptions,
    /// Built on first use, since most plans have no constant to evaluate.
    simplifier: OnceCell<ExprSimplifier>,
}

impl Rewriter<'_> {
    fn rewrite(&self, expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
        match expr {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) if is_comparison(op) => {
                if let Some((value, wall)) = self.unwrap_pair(&left, &right, schema) {
                    Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(value),
                        op,
                        Box::new(wall),
                    ))))
                } else if let Some((value, wall)) = self.unwrap_pair(&right, &left, schema) {
                    Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(wall),
                        op,
                        Box::new(value),
                    ))))
                } else {
                    Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr {
                        left,
                        op,
                        right,
                    })))
                }
            }
            // Spark rewrites a one-value IN to an equality before unwrapping the cast.
            // Longer lists of constants unwrap the same way.
            Expr::InList(InList {
                expr,
                list,
                negated,
            }) => match list
                .iter()
                .map(|value| self.unwrap_pair(&expr, value, schema))
                .collect::<Option<Vec<_>>>()
            {
                Some(mut pairs) if !pairs.is_empty() => {
                    let value = match pairs.first() {
                        Some((v, _)) => v.clone(),
                        None => {
                            return Ok(Transformed::no(Expr::InList(InList {
                                expr,
                                list,
                                negated,
                            })));
                        }
                    };
                    let walls = pairs.drain(..).map(|(_, wall)| wall).collect();
                    Ok(Transformed::yes(Expr::InList(InList::new(
                        Box::new(value),
                        walls,
                        negated,
                    ))))
                }
                _ => Ok(Transformed::no(Expr::InList(InList {
                    expr,
                    list,
                    negated,
                }))),
            },
            Expr::TryCast(TryCast { expr: value, field }) => {
                self.rewrite_top_cast(*value, field, schema, true)
            }
            Expr::Cast(Cast { expr: value, field }) => {
                self.rewrite_top_cast(*value, field, schema, false)
            }
            expr => Ok(Transformed::no(expr)),
        }
    }

    fn rewrite_top_cast(
        &self,
        value: Expr,
        field: FieldRef,
        schema: &DFSchema,
        is_try: bool,
    ) -> Result<Transformed<Expr>> {
        let Transformed {
            data: value,
            transformed,
            ..
        } = value.transform_down(|e| self.rewrite(e, schema))?;
        let source_field = value.to_field(schema)?.1;
        let value_type = source_field.data_type();
        let value_leaf = unwrap_dictionary_and_ree(value_type);
        let unpack_top = |value: Expr| {
            if value_type == value_leaf {
                value
            } else {
                cast(value, value_leaf.clone())
            }
        };

        let effective_field = effective_cast_target_field(source_field.as_ref(), &field, is_try);
        let target_meta = effective_field.metadata();

        // Scalar functions may acquire string casts during type coercion, after the Spark
        // resolver has handled explicit casts. Render timestamps in the session time zone (falling
        // back to the array's own zone when no session time zone is configured, e.g. Flight SQL
        // prior to `SET timezone`) and format `TIME(0..9)` and `TIMESTAMP_NTZ` with Spark's
        // canonical string representation. Leave top-level `Union` inputs to Arrow's native cast.
        if field.data_type().is_string()
            && !matches!(value_leaf, DataType::Union(_, _))
            && (data_type_contains_time(value_type) || has_any_timestamp(value_type))
        {
            let timezone = self
                .session_tz
                .as_ref()
                .map(|tz| Arc::from(tz.session_timezone));
            let udf = match field.data_type() {
                DataType::LargeUtf8 => ScalarUDF::from(ToLargeUtf8::new().with_timezone(timezone)),
                DataType::Utf8View => ScalarUDF::from(ToUtf8View::new().with_timezone(timezone)),
                _ => ScalarUDF::from(ToUtf8::new().with_timezone(timezone)),
            };
            let str_expr = udf.call(vec![value]);
            let out = if target_meta.is_empty() {
                str_expr
            } else {
                let target =
                    if !effective_field.is_nullable() && logical_values_nullable(value_type) {
                        Arc::new(effective_field.as_ref().clone().with_nullable(true))
                    } else {
                        effective_field
                    };
                cast_or_try_cast_field(str_expr, target, is_try)
            };
            return Ok(Transformed::new(out, true, TreeNodeRecursion::Jump));
        }

        if let Some(tz) = &self.session_tz {
            if matches!(field.data_type(), DataType::Date32 | DataType::Date64)
                && let DataType::Timestamp(_, Some(label)) = value_leaf
                && (tz.converts || label.as_ref() != tz.timezone.as_ref())
            {
                let date32 = ScalarUDF::from(Date::new(is_try))
                    .call(vec![unpack_top(value), lit(tz.session_timezone)]);
                let out =
                    if *effective_field.data_type() == DataType::Date32 && target_meta.is_empty() {
                        date32
                    } else {
                        cast_or_try_cast_field(date32, effective_field, is_try)
                    };
                return Ok(Transformed::new(out, true, TreeNodeRecursion::Jump));
            }

            if matches!(field.data_type(), DataType::Time32(_) | DataType::Time64(_))
                && matches!(value_leaf, DataType::Timestamp(_, Some(_)))
            {
                let time_expr = cast_timestamp_ltz_to_time(
                    unpack_top(value),
                    field.data_type().clone(),
                    tz.session_timezone,
                    is_try,
                );
                let with_meta = if target_meta.is_empty() {
                    time_expr
                } else {
                    cast_or_try_cast_field(time_expr, Arc::clone(&effective_field), is_try)
                };
                let truncated = truncate_time_expr_if_needed(
                    with_meta,
                    Some(source_field.as_ref()),
                    &effective_field,
                );
                return Ok(Transformed::new(truncated, true, TreeNodeRecursion::Jump));
            }

            if let DataType::Timestamp(unit, Some(label)) = field.data_type() {
                let unit = *unit;
                let matches_timezone = label.as_ref() == tz.timezone.as_ref();
                if matches!(
                    value_leaf,
                    DataType::Timestamp(_, None) | DataType::Date32 | DataType::Date64
                ) {
                    let downscales = matches!(
                        value_leaf,
                        DataType::Timestamp(from_unit, None)
                            if unit_rank(*from_unit) > unit_rank(unit)
                    );
                    let (target_tz_str, leaf_converts) = if matches_timezone {
                        (tz.session_timezone, tz.converts)
                    } else {
                        let converts = SparkTimeZone::parse(label)
                            .ok()
                            .is_some_and(|parsed| !parsed.is_fixed_zero_offset());
                        (label.as_ref(), converts)
                    };
                    if leaf_converts || downscales {
                        let out = ScalarUDF::from(
                            ConvertTz::cast(is_try)
                                .with_output_timezone(Some(Arc::clone(label)))
                                .with_target_field(Some(effective_field)),
                        )
                        .call(vec![
                            lit(target_tz_str),
                            lit("UTC"),
                            unpack_top(value),
                        ]);
                        return Ok(Transformed::new(out, true, TreeNodeRecursion::Jump));
                    }
                }
                if matches!(
                    value_leaf,
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                ) {
                    let parse_tz = if matches_timezone {
                        tz.session_timezone
                    } else {
                        label.as_ref()
                    };
                    let ansi_mode = self.config.execution.enable_ansi_mode;
                    let udf = ScalarUDF::from(
                        Timestamp::try_new(Some(Arc::from(parse_tz)), ansi_mode, is_try)?
                            .with_time_unit(unit),
                    );
                    let instant = udf.call(vec![unpack_top(value)]);
                    let leaf_target = if !effective_field.is_nullable() {
                        Arc::new(effective_field.as_ref().clone().with_nullable(true))
                    } else {
                        effective_field
                    };
                    let out = if matches_timezone && leaf_target.metadata().is_empty() {
                        instant
                    } else {
                        cast_or_try_cast_field(instant, leaf_target, is_try)
                    };
                    return Ok(Transformed::new(out, true, TreeNodeRecursion::Jump));
                }
            }
        }

        if (value_leaf.is_nested()
            || unwrap_dictionary_and_ree(field.data_type()).is_nested()
            || matches!(
                field.data_type(),
                DataType::Dictionary(..) | DataType::RunEndEncoded(..)
            ))
            && check_nested_session_cast(
                value_type,
                field.data_type(),
                self.session_tz.as_ref().map(|tz| tz.timezone.as_ref()),
                is_try,
                self.session_tz.as_ref().is_some_and(|tz| tz.converts),
                false,
            ) == Some(true)
        {
            let check_safe = is_try
                || (!self.config.execution.enable_ansi_mode && !is_type_only_cast_field(&field));
            validate_nested_cast_nullability(
                source_field.as_ref(),
                effective_field.as_ref(),
                check_safe,
                StructMatchMode::ArrowCast,
            )?;
            let from_tz = self
                .session_tz
                .as_ref()
                .map_or("UTC", |tz| tz.session_timezone);
            let out_tz = self
                .session_tz
                .as_ref()
                .map(|tz| Arc::from(tz.timezone.as_ref()));
            let out = ScalarUDF::from(
                ConvertTz::cast(is_try)
                    .with_output_timezone(out_tz)
                    .with_target_field(Some(effective_field)),
            )
            .call(vec![lit(from_tz), lit("UTC"), value]);
            return Ok(Transformed::new(out, true, TreeNodeRecursion::Jump));
        }

        Ok(Transformed::new(
            cast_or_try_cast_field(value, field, is_try),
            transformed,
            TreeNodeRecursion::Jump,
        ))
    }

    /// Returns the TIMESTAMP_NTZ value under `cast_expr` and the wall-clock time of `constant`
    /// in the time zone of the cast, when that time casts back to the constant.
    fn unwrap_pair(
        &self,
        cast_expr: &Expr,
        constant: &Expr,
        schema: &DFSchema,
    ) -> Option<(Expr, Expr)> {
        let tz = self.session_tz.as_ref()?;
        let Expr::Cast(Cast { expr: value, field }) = cast_expr else {
            return None;
        };
        let DataType::Timestamp(unit, Some(timezone)) = field.data_type() else {
            return None;
        };
        // A constant value is converted like any other cast, and the optimizer folds the
        // comparison, like Spark's constant folding before it unwraps casts.
        if is_foldable_constant(value) {
            return None;
        }
        let DataType::Timestamp(value_unit, None) = value.get_type(schema).ok()? else {
            return None;
        };
        let utc_ticks = self.timestamp_constant_ticks(constant, *unit, schema)?;
        let cast_tz = if timezone.as_ref() == tz.timezone.as_ref() {
            tz.spark_tz
        } else {
            SparkTimeZone::parse(timezone).ok()?
        };
        let wall = cast_tz.bijective_monotone_local_ticks(utc_ticks, *unit)?;
        if !is_in_chrono_datetime_range(wall, *unit) {
            return None;
        }
        let value = if value_unit == *unit {
            value.as_ref().clone()
        } else {
            cast(value.as_ref().clone(), DataType::Timestamp(*unit, None))
        };
        Some((value, lit(timestamp_scalar(wall, *unit))))
    }

    /// The value of a constant expression, rewriting any inner session-timezone casts first before
    /// folding like Spark's constant folding.
    fn constant_value(&self, constant: &Expr, schema: &DFSchema) -> Option<ScalarValue> {
        if !is_foldable_constant(constant) {
            return None;
        }
        let constant = match constant {
            Expr::Literal(..) => constant.clone(),
            _ => {
                let rewritten = constant
                    .clone()
                    .transform_down(|expr| self.rewrite(expr, schema))
                    .ok()?
                    .data;
                self.simplifier
                    .get_or_init(|| {
                        ExprSimplifier::new(
                            SimplifyContext::builder()
                                .with_schema(Arc::new(DFSchema::empty()))
                                .with_config_options(Arc::new(self.config.clone()))
                                .with_query_execution_start_time(
                                    effective_query_start(self.config, None).to_datetime_utc(),
                                )
                                .build(),
                        )
                    })
                    .simplify(rewritten)
                    .ok()?
            }
        };
        match constant {
            Expr::Literal(value, _) => Some(value),
            _ => None,
        }
    }

    /// The UTC ticks of a TIMESTAMP constant in `unit`, evaluating a constant expression such as
    /// `TIMESTAMP '...' - INTERVAL 1 DAY` like Spark's constant folding.
    fn timestamp_constant_ticks(
        &self,
        constant: &Expr,
        unit: TimeUnit,
        schema: &DFSchema,
    ) -> Option<i64> {
        let value = self.constant_value(constant, schema)?;
        let ticks = match (value, unit) {
            (ScalarValue::TimestampSecond(Some(v), Some(_)), TimeUnit::Second)
            | (ScalarValue::TimestampMillisecond(Some(v), Some(_)), TimeUnit::Millisecond)
            | (ScalarValue::TimestampMicrosecond(Some(v), Some(_)), TimeUnit::Microsecond)
            | (ScalarValue::TimestampNanosecond(Some(v), Some(_)), TimeUnit::Nanosecond) => v,
            _ => return None,
        };
        is_in_chrono_datetime_range(ticks, unit).then_some(ticks)
    }
}

fn is_in_chrono_datetime_range(ticks: i64, unit: TimeUnit) -> bool {
    match unit {
        TimeUnit::Second => chrono::DateTime::from_timestamp(ticks, 0).is_some(),
        TimeUnit::Millisecond => chrono::DateTime::from_timestamp_millis(ticks).is_some(),
        TimeUnit::Microsecond => chrono::DateTime::from_timestamp_micros(ticks).is_some(),
        TimeUnit::Nanosecond => true,
    }
}

/// Whether the plan node has a cast to TIMESTAMP / TIMESTAMP_NTZ, STRING (top-level or nested),
/// DATE, or TIME that may depend on the session time zone or Spark `TIME -> STRING` formatting.
fn has_timestamp_cast(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply_expressions(|expr| {
        expr.apply(|expr| {
            found = matches!(
                expr,
                Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. })
                    if has_any_timestamp(field.data_type())
                        || has_any_string(field.data_type())
                        || matches!(
                            field.data_type(),
                            DataType::Date32
                                | DataType::Date64
                                | DataType::Time32(_)
                                | DataType::Time64(_)
                        )
            );
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })
    })?;
    Ok(found)
}

/// Whether the type is or contains any `Utf8` / `LargeUtf8` / `Utf8View` values.
fn has_any_string(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => true,
        DataType::Dictionary(_, inner) => has_any_string(inner),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => has_any_string(field.data_type()),
        DataType::Struct(fields) => fields.iter().any(|field| has_any_string(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| has_any_string(field.data_type())),
        _ => false,
    }
}

/// Whether the type is or contains any `Timestamp` (`Some(_)` or `None`) values.
fn has_any_timestamp(data_type: &DataType) -> bool {
    match data_type {
        DataType::Timestamp(_, _) => true,
        DataType::Dictionary(_, inner) => has_any_timestamp(inner),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => has_any_timestamp(field.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| has_any_timestamp(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| has_any_timestamp(field.data_type())),
        _ => false,
    }
}

fn is_valid_dict_key(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    )
}

fn is_valid_run_end(dt: &DataType) -> bool {
    matches!(dt, DataType::Int16 | DataType::Int32 | DataType::Int64)
}

fn validate_encoding_layers(dt: &DataType) -> bool {
    let mut cur = dt;
    loop {
        match cur {
            DataType::Dictionary(k, v) => {
                if !is_valid_dict_key(k) {
                    return false;
                }
                cur = v.as_ref();
            }
            DataType::RunEndEncoded(re, v) => {
                if !is_valid_run_end(re.data_type()) {
                    return false;
                }
                cur = v.data_type();
            }
            _ => return true,
        }
    }
}

/// Checks whether `(from -> to)` is structurally compatible for [`ConvertTz`]'s single-pass
/// container walker and returns `Some(true)` when at least one matched leaf requires timezone
/// conversion, nested `STRING -> TIMESTAMP` parsing, Spark `TIME`/`TIMESTAMP -> STRING`
/// formatting, or a `Union` container changes child types (which `arrow::compute::cast` cannot
/// execute directly).
fn check_nested_session_cast(
    from: &DataType,
    to: &DataType,
    session_tz_label: Option<&str>,
    is_try: bool,
    converts: bool,
    allow_arrow_positional_fallback: bool,
) -> Option<bool> {
    if !validate_encoding_layers(from) || !validate_encoding_layers(to) {
        return None;
    }
    if let (DataType::Dictionary(sk, _), DataType::Dictionary(dk, _)) = (from, to)
        && !can_cast_types(sk, dk)
    {
        return None;
    }
    let arrow_fallback =
        allows_arrow_positional_struct_fallback(from, to, allow_arrow_positional_fallback);

    match (
        unwrap_dictionary_and_ree(from),
        unwrap_dictionary_and_ree(to),
    ) {
        (DataType::Timestamp(from_unit, None), DataType::Timestamp(to_unit, Some(label))) => {
            let leaf_converts = if session_tz_label.is_some_and(|tz| label.as_ref() == tz) {
                converts
            } else {
                SparkTimeZone::parse(label)
                    .ok()
                    .is_some_and(|tz| !tz.is_fixed_zero_offset())
            };
            Some(leaf_converts || unit_rank(*from_unit) > unit_rank(*to_unit))
        }
        (DataType::Date32 | DataType::Date64, DataType::Timestamp(_, Some(label))) => {
            let leaf_converts = if session_tz_label.is_some_and(|tz| label.as_ref() == tz) {
                converts
            } else {
                SparkTimeZone::parse(label)
                    .ok()
                    .is_some_and(|tz| !tz.is_fixed_zero_offset())
            };
            Some(leaf_converts)
        }
        (DataType::Timestamp(from_unit, Some(_)), DataType::Timestamp(to_unit, None)) => Some(
            (session_tz_label.is_some() && converts) || unit_rank(*from_unit) > unit_rank(*to_unit),
        ),
        (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, DataType::Timestamp(_, _)) => {
            Some(true)
        }
        (
            DataType::Time32(_) | DataType::Time64(_) | DataType::Timestamp(_, _),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) => Some(true),
        (DataType::Null, _) => Some(false),
        (DataType::Struct(sf), DataType::Struct(tf)) => {
            let use_positional = StructMatchMode::ArrowCast.uses_positional(sf, tf);
            let mut any_conv = false;
            if !use_positional {
                for t_field in tf {
                    if let Some(s_field) = sf.iter().find(|s| s.name() == t_field.name()) {
                        if !is_try && s_field.data_type().is_null() && !t_field.is_nullable() {
                            return None;
                        }
                        any_conv |= check_nested_session_cast(
                            s_field.data_type(),
                            t_field.data_type(),
                            session_tz_label,
                            is_try,
                            converts,
                            arrow_fallback,
                        )?;
                    } else if !t_field.is_nullable() {
                        return None;
                    }
                }
            } else {
                // DataFusion's `nested_struct::cast_column` rejects structs with no overlapping
                // field names rather than falling back to positional casting. Only allow
                // unaligned positional fallback inside containers routed directly to `arrow-cast`.
                if sf.len() != tf.len() || (!arrow_fallback && !has_aligned_field_names(sf, tf)) {
                    return None;
                }
                for (s_field, t_field) in sf.iter().zip(tf.iter()) {
                    if !is_try && s_field.data_type().is_null() && !t_field.is_nullable() {
                        return None;
                    }
                    any_conv |= check_nested_session_cast(
                        s_field.data_type(),
                        t_field.data_type(),
                        session_tz_label,
                        is_try,
                        converts,
                        arrow_fallback,
                    )?;
                }
            }
            Some(any_conv)
        }
        (from_list, to_list)
            if let (Some(sf), Some(tf)) =
                (list_element_field(from_list), list_element_field(to_list)) =>
        {
            if let (DataType::FixedSizeList(_, s_sz), DataType::FixedSizeList(_, t_sz)) =
                (from_list, to_list)
                && s_sz != t_sz
            {
                return None;
            }
            if !is_try && sf.data_type().is_null() && sf.is_nullable() && !tf.is_nullable() {
                return None;
            }
            check_nested_session_cast(
                sf.data_type(),
                tf.data_type(),
                session_tz_label,
                is_try,
                converts,
                arrow_fallback || is_cross_shell_list_pair(from_list, to_list),
            )
        }
        (DataType::Map(se, s_sorted), DataType::Map(te, t_sorted))
            if s_sorted == t_sorted || !*t_sorted =>
        {
            let (DataType::Struct(skv), DataType::Struct(tkv)) = (se.data_type(), te.data_type())
            else {
                return None;
            };
            let ([sk, sv], [tk, tv]) = (skv.as_ref(), tkv.as_ref()) else {
                return None;
            };
            let k_conv = check_nested_session_cast(
                sk.data_type(),
                tk.data_type(),
                session_tz_label,
                is_try,
                converts,
                arrow_fallback,
            )?;
            let v_conv = check_nested_session_cast(
                sv.data_type(),
                tv.data_type(),
                session_tz_label,
                is_try,
                converts,
                arrow_fallback,
            )?;
            Some(k_conv || v_conv)
        }
        (DataType::Union(sf, sm), DataType::Union(tf, tm))
            if sm == tm
                && sf.len() == tf.len()
                && sf
                    .iter()
                    .zip(tf.iter())
                    .all(|((lid, _), (rid, _))| lid == rid) =>
        {
            let mut any_conv = false;
            for ((_, sc), (_, tc)) in sf.iter().zip(tf.iter()) {
                any_conv |= check_nested_session_cast(
                    sc.data_type(),
                    tc.data_type(),
                    session_tz_label,
                    is_try,
                    converts,
                    true,
                )?;
            }
            Some(any_conv || sf != tf)
        }
        (s, t) => can_cast_types(s, t).then_some(false),
    }
}

fn cast_or_try_cast_field(expr: Expr, field: FieldRef, is_try: bool) -> Expr {
    if is_try {
        Expr::TryCast(TryCast::new_from_field(Box::new(expr), field))
    } else {
        Expr::Cast(Cast::new_from_field(Box::new(expr), field))
    }
}

fn is_comparison(op: Operator) -> bool {
    matches!(
        op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
    )
}

/// Whether the expression is a constant that the optimizer evaluates before comparing it.
fn is_foldable_constant(expr: &Expr) -> bool {
    !expr
        .exists(|expr| {
            Ok(match expr {
                Expr::Literal(..)
                | Expr::Cast(_)
                | Expr::TryCast(_)
                | Expr::BinaryExpr(_)
                | Expr::Negative(_) => false,
                // Functions without arguments, such as `current_timestamp()`, depend on the query
                // execution time.
                Expr::ScalarFunction(function) => match function.func.signature().volatility {
                    Volatility::Immutable => false,
                    Volatility::Stable => function.args.is_empty(),
                    Volatility::Volatile => true,
                },
                _ => true,
            })
        })
        .unwrap_or(true)
}

fn timestamp_scalar(value: i64, unit: TimeUnit) -> ScalarValue {
    match unit {
        TimeUnit::Second => ScalarValue::TimestampSecond(Some(value), None),
        TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(Some(value), None),
        TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(Some(value), None),
        TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(Some(value), None),
    }
}
