// SPDX-License-Identifier: Apache-2.0

//! Spark's casts between TIMESTAMP_NTZ and TIMESTAMP, which use the session time zone.

use std::cell::OnceCell;
use std::sync::Arc;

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
    try_cast,
};
use sail_common::datetime::calendar::MICROS_PER_DAY;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{
    has_unique_field_names, struct_fields_by_name, struct_names_same_unique_set,
    unwrap_dictionary_and_ree,
};
use sail_common_datafusion::session::time_zone::session_time_zone;
use sail_common_datafusion::time_truncate::truncate_time_expr_if_needed;
use sail_common_datafusion::utils::datetime::arrow_timezone_label;
use sail_function::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use sail_function::scalar::datetime::convert_tz::{ConvertTz, has_timestamp_ntz};
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::cast_timestamp_ltz_to_time;
use sail_function::scalar::r#struct::struct_rename::all_nested_structs_coercible_by_name;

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
    let Some(timezone) = session_time_zone(config) else {
        return Ok(plan);
    };
    let session_timezone = timezone;
    let spark_tz = SparkTimeZone::parse(session_timezone)
        .map_err(|e| datafusion_common::DataFusionError::Configuration(e.to_string()))?;
    let timezone = &arrow_timezone_label(session_timezone);
    let is_non_arrow_zone = timezone.as_ref() == "UTC" && !spark_tz.is_fixed_zero_offset();
    let rewriter = Rewriter {
        session_timezone,
        spark_tz,
        is_non_arrow_zone,
        timezone,
        converts: !spark_tz.is_fixed_zero_offset(),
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

struct Rewriter<'a> {
    session_timezone: &'a str,
    spark_tz: SparkTimeZone,
    /// True when `arrow_timezone_label` falls back to `"UTC"` for a non-zero session time zone
    /// (`SystemV/*DT` DST zones and sub-minute fixed offsets such as `+05:30:45`).
    is_non_arrow_zone: bool,
    timezone: &'a str,
    /// Whether casts to the session time zone convert, which they need for DST gaps and overlaps,
    /// and for a fixed offset near the ends of Chrono's range, where Arrow's cast panics.
    converts: bool,
    config: &'a ConfigOptions,
    /// Built on first use, since most plans have no constant to evaluate.
    simplifier: OnceCell<ExprSimplifier>,
}

impl Rewriter<'_> {
    fn rewrite(&self, expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
        match expr {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) if is_comparison(op) => {
                if let Some(expr) = self.unwrap_date_cast(&left, op, &right, schema) {
                    Ok(Transformed::yes(expr))
                } else if let Some(expr) = op
                    .swap()
                    .and_then(|op| self.unwrap_date_cast(&right, op, &left, schema))
                {
                    Ok(Transformed::yes(expr))
                } else if let Some((value, wall)) = self.unwrap_pair(&left, &right, schema) {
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
                Some(pairs) if !pairs.is_empty() => {
                    let value = pairs[0].0.clone();
                    let walls = pairs.into_iter().map(|(_, wall)| wall).collect();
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

        // Scalar functions may acquire string casts during type coercion, after the Spark
        // resolver has handled explicit casts. Render their timestamps in the same zone.
        if field.data_type().is_string() && has_timestamp(value_type) {
            let timezone = Some(Arc::from(self.session_timezone));
            let udf = match field.data_type() {
                DataType::LargeUtf8 => ScalarUDF::from(ToLargeUtf8::new().with_timezone(timezone)),
                DataType::Utf8View => ScalarUDF::from(ToUtf8View::new().with_timezone(timezone)),
                _ => ScalarUDF::from(ToUtf8::new().with_timezone(timezone)),
            };
            return Ok(Transformed::new(
                udf.call(vec![value]),
                true,
                TreeNodeRecursion::Jump,
            ));
        }

        if matches!(field.data_type(), DataType::Date32 | DataType::Date64)
            && let DataType::Timestamp(unit, Some(label)) = value_leaf
        {
            if self.is_non_arrow_zone {
                let date32 = ScalarUDF::from(Date::new(is_try))
                    .call(vec![value, lit(self.session_timezone)]);
                let out = if *field.data_type() == DataType::Date32 && field.metadata().is_empty() {
                    date32
                } else {
                    cast_or_try_cast_field(date32, field, is_try)
                };
                return Ok(Transformed::new(out, true, TreeNodeRecursion::Jump));
            }
            if label.as_ref() != self.timezone {
                // Spark takes the date in the session time zone, whatever zone labels the
                // values. Arrow takes it in the zone of the label, which keeps the instants.
                let relabeled = cast(
                    value,
                    DataType::Timestamp(*unit, Some(Arc::from(self.timezone))),
                );
                return Ok(Transformed::new(
                    cast_or_try_cast_field(relabeled, field, is_try),
                    true,
                    TreeNodeRecursion::Jump,
                ));
            }
        }

        if matches!(field.data_type(), DataType::Time32(_) | DataType::Time64(_))
            && let DataType::Timestamp(unit, Some(label)) = value_leaf
            && (self.converts || label.as_ref() != self.timezone)
        {
            let time_expr = cast_timestamp_ltz_to_time(
                value,
                *unit,
                field.data_type().clone(),
                self.session_timezone,
                is_try,
            );
            let with_meta = if field.metadata().is_empty() {
                time_expr
            } else {
                cast_or_try_cast_field(time_expr, Arc::clone(&field), is_try)
            };
            let truncated =
                truncate_time_expr_if_needed(with_meta, Some(source_field.as_ref()), &field);
            return Ok(Transformed::new(truncated, true, TreeNodeRecursion::Jump));
        }

        if self.converts
            && let DataType::Timestamp(unit, Some(label)) = field.data_type()
            && label.as_ref() == self.timezone
        {
            let unit = *unit;
            if matches!(value_leaf, DataType::Timestamp(_, None))
                || (self.is_non_arrow_zone
                    && matches!(value_leaf, DataType::Date32 | DataType::Date64))
            {
                let instant = self.session_timestamp(
                    cast_or_try_cast(
                        value,
                        DataType::Timestamp(TimeUnit::Microsecond, None),
                        is_try,
                    ),
                    label,
                    is_try,
                );
                let out = if unit == TimeUnit::Microsecond && field.metadata().is_empty() {
                    instant
                } else {
                    cast_or_try_cast_field(instant, field, is_try)
                };
                return Ok(Transformed::new(out, true, TreeNodeRecursion::Jump));
            }
            if matches!(
                value_leaf,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) {
                let ansi_mode = self.config.execution.enable_ansi_mode;
                let udf = ScalarUDF::from(Timestamp::try_new(
                    Some(Arc::from(self.session_timezone)),
                    ansi_mode,
                    is_try,
                )?);
                let instant = udf.call(vec![value]);
                let leaf_target = if (!ansi_mode || is_try) && !field.is_nullable() {
                    Arc::new(field.as_ref().clone().with_nullable(true))
                } else {
                    field
                };
                let out = if unit == TimeUnit::Microsecond && leaf_target.metadata().is_empty() {
                    instant
                } else {
                    cast_or_try_cast_field(instant, leaf_target, is_try)
                };
                return Ok(Transformed::new(out, true, TreeNodeRecursion::Jump));
            }
        }

        if self.converts
            && let Some(types) = nested_session_cast_types(
                value_type,
                field.data_type(),
                self.timezone,
                self.is_non_arrow_zone,
            )
            && types.converted
        {
            // ConvertTz converts the TIMESTAMP_NTZ values of a nested value together.
            let instant = self.session_timestamp(
                cast_or_try_cast(value, types.timestamp_ntz, is_try),
                &Arc::from(self.timezone),
                is_try,
            );
            let out = if types.timestamp_is_target && field.metadata().is_empty() {
                instant
            } else {
                cast_or_try_cast_field(instant, field, is_try)
            };
            return Ok(Transformed::new(out, true, TreeNodeRecursion::Jump));
        }

        Ok(Transformed::new(
            cast_or_try_cast_field(value, field, is_try),
            transformed,
            TreeNodeRecursion::Jump,
        ))
    }

    /// The TIMESTAMP_NTZ values, which are microseconds, as TIMESTAMP in the session time zone.
    fn session_timestamp(&self, value: Expr, label: &Arc<str>, is_try: bool) -> Expr {
        ScalarUDF::from(ConvertTz::cast(is_try).with_output_timezone(Some(Arc::clone(label))))
            .call(vec![lit(self.session_timezone), lit("UTC"), value])
    }

    /// Returns the TIMESTAMP_NTZ value under `cast_expr` and the wall-clock time of `constant`
    /// in the time zone of the cast, when that time casts back to the constant.
    fn unwrap_pair(
        &self,
        cast_expr: &Expr,
        constant: &Expr,
        schema: &DFSchema,
    ) -> Option<(Expr, Expr)> {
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
        let utc_ticks = self.timestamp_constant_ticks(constant, *unit)?;
        let cast_tz = if timezone.as_ref() == self.timezone {
            self.spark_tz
        } else {
            SparkTimeZone::parse(timezone).ok()?
        };
        let wall = cast_tz.utc_to_local_ticks(utc_ticks, *unit)?;
        if !is_in_chrono_datetime_range(wall, *unit)
            || cast_tz.local_to_utc_ticks(wall, *unit) != Some(utc_ticks)
        {
            return None;
        }
        let value = if value_unit == *unit {
            value.as_ref().clone()
        } else {
            cast(value.as_ref().clone(), DataType::Timestamp(*unit, None))
        };
        Some((value, lit(timestamp_scalar(wall, *unit))))
    }

    /// Spark's comparison of the date of a TIMESTAMP with a DATE constant, which compares the
    /// TIMESTAMP with the start of the day in the session time zone (`unwrapDateToTimestamp`), so
    /// that Parquet can prune with it. A TIMESTAMP whose Arrow label already matches an
    /// Arrow-representable session time zone casts like Spark already, and DataFusion's optimizer
    /// unwraps that cast directly.
    fn unwrap_date_cast(
        &self,
        cast_expr: &Expr,
        op: Operator,
        constant: &Expr,
        schema: &DFSchema,
    ) -> Option<Expr> {
        let Expr::Cast(Cast { expr: value, field }) = cast_expr else {
            return None;
        };
        if *field.data_type() != DataType::Date32 {
            return None;
        }
        let DataType::Timestamp(unit, Some(label)) = value.get_type(schema).ok()? else {
            return None;
        };
        if !self.is_non_arrow_zone && label.as_ref() == self.timezone {
            return None;
        }
        let Some(ScalarValue::Date32(Some(days))) = self.constant_value(constant) else {
            return None;
        };
        let start = self.day_start(days, unit, &label)?;
        let end = self.day_start(days.checked_add(1)?, unit, &label)?;
        let value = value.as_ref().clone();
        Some(match op {
            Operator::Eq => value.clone().gt_eq(start).and(value.lt(end)),
            Operator::NotEq => value.clone().lt(start).or(value.gt_eq(end)),
            Operator::Lt => value.lt(start),
            Operator::LtEq => value.lt(end),
            Operator::Gt => value.gt_eq(end),
            Operator::GtEq => value.gt_eq(start),
            _ => return None,
        })
    }

    /// The start of the day `days` in the session time zone, labelled with `label`. Returns `None`
    /// when midnight is in a DST gap.
    fn day_start(&self, days: i32, unit: TimeUnit, label: &Arc<str>) -> Option<Expr> {
        let local_midnight_micros = i64::from(days).checked_mul(MICROS_PER_DAY)?;
        let micros = self
            .spark_tz
            .local_to_utc_ticks(local_midnight_micros, TimeUnit::Microsecond)?;
        if self
            .spark_tz
            .utc_to_local_ticks(micros, TimeUnit::Microsecond)
            != Some(local_midnight_micros)
        {
            return None;
        }
        let value = match unit {
            TimeUnit::Second => {
                if micros % 1_000_000 != 0 {
                    return None;
                }
                micros / 1_000_000
            }
            TimeUnit::Millisecond => {
                if micros % 1_000 != 0 {
                    return None;
                }
                micros / 1_000
            }
            TimeUnit::Microsecond => micros,
            TimeUnit::Nanosecond => micros.checked_mul(1_000)?,
        };
        let label = Some(Arc::clone(label));
        Some(lit(match unit {
            TimeUnit::Second => ScalarValue::TimestampSecond(Some(value), label),
            TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(Some(value), label),
            TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(Some(value), label),
            TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(Some(value), label),
        }))
    }

    /// The value of a constant expression, which the optimizer evaluates like Spark's constant
    /// folding.
    fn constant_value(&self, constant: &Expr) -> Option<ScalarValue> {
        if !is_foldable_constant(constant) {
            return None;
        }
        let constant = match constant {
            Expr::Literal(..) => constant.clone(),
            _ => self
                .simplifier
                .get_or_init(|| {
                    ExprSimplifier::new(
                        SimplifyContext::builder()
                            .with_schema(Arc::new(DFSchema::empty()))
                            .with_config_options(Arc::new(self.config.clone()))
                            .build(),
                    )
                })
                .simplify(constant.clone())
                .ok()?,
        };
        match constant {
            Expr::Literal(value, _) => Some(value),
            _ => None,
        }
    }

    /// The UTC ticks of a TIMESTAMP constant in `unit`, evaluating a constant expression such as
    /// `TIMESTAMP '...' - INTERVAL 1 DAY` like Spark's constant folding.
    fn timestamp_constant_ticks(&self, constant: &Expr, unit: TimeUnit) -> Option<i64> {
        let value = self.constant_value(constant)?;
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

/// Whether the plan node has a cast to TIMESTAMP, STRING, DATE, or TIME that may depend on the
/// session time zone.
fn has_timestamp_cast(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply_expressions(|expr| {
        expr.apply(|expr| {
            found = matches!(
                expr,
                Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. })
                    if has_timestamp(field.data_type())
                        || field.data_type().is_string()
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

/// Whether the type is or has TIMESTAMP values.
fn has_timestamp(data_type: &DataType) -> bool {
    match data_type {
        DataType::Timestamp(_, Some(_)) => true,
        DataType::Dictionary(_, inner) => has_timestamp(inner),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => has_timestamp(field.data_type()),
        DataType::Struct(fields) => fields.iter().any(|field| has_timestamp(field.data_type())),
        _ => false,
    }
}

struct NestedSessionCastTypes {
    timestamp_ntz: DataType,
    converted: bool,
    timestamp_is_target: bool,
}

/// The intermediate TIMESTAMP_NTZ container type for a nested cast whose session-dependent leaves
/// are TIMESTAMP_NTZ -> TIMESTAMP (or DATE -> TIMESTAMP under `convert_dates`), or `None` when the
/// cast has no nested container or cannot be converted together by [`ConvertTz`].
fn nested_session_cast_types(
    from: &DataType,
    to: &DataType,
    timezone: &str,
    convert_dates: bool,
) -> Option<NestedSessionCastTypes> {
    if !to.is_nested() {
        return None;
    }
    nested_session_cast_types_inner(from, to, timezone, convert_dates)
}

fn nested_session_cast_types_inner(
    from: &DataType,
    to: &DataType,
    timezone: &str,
    convert_dates: bool,
) -> Option<NestedSessionCastTypes> {
    let with_type = |field: &FieldRef, data_type: DataType| {
        Arc::new(field.as_ref().clone().with_data_type(data_type))
    };
    let nested = |from: &FieldRef, to: &FieldRef, f: &dyn Fn(FieldRef) -> DataType| {
        let types = nested_session_cast_types_inner(
            from.data_type(),
            to.data_type(),
            timezone,
            convert_dates,
        )?;
        Some(NestedSessionCastTypes {
            timestamp_ntz: f(with_type(to, types.timestamp_ntz)),
            converted: types.converted,
            timestamp_is_target: types.timestamp_is_target,
        })
    };
    match (from, to) {
        (DataType::Timestamp(_, None), DataType::Timestamp(unit, Some(label)))
            if label.as_ref() == timezone =>
        {
            Some(NestedSessionCastTypes {
                timestamp_ntz: DataType::Timestamp(TimeUnit::Microsecond, None),
                converted: true,
                timestamp_is_target: *unit == TimeUnit::Microsecond,
            })
        }
        (DataType::Date32 | DataType::Date64, DataType::Timestamp(unit, Some(label)))
            if convert_dates && label.as_ref() == timezone =>
        {
            Some(NestedSessionCastTypes {
                timestamp_ntz: DataType::Timestamp(TimeUnit::Microsecond, None),
                converted: true,
                timestamp_is_target: *unit == TimeUnit::Microsecond,
            })
        }
        // A TIMESTAMP_NTZ value that stays TIMESTAMP_NTZ passes the conversion as its integer.
        (DataType::Timestamp(from_unit, None), DataType::Timestamp(to_unit, None))
            if from_unit == to_unit =>
        {
            Some(NestedSessionCastTypes {
                timestamp_ntz: DataType::Int64,
                converted: false,
                timestamp_is_target: false,
            })
        }
        (DataType::List(from), DataType::List(to)) => nested(from, to, &DataType::List),
        (DataType::LargeList(from), DataType::LargeList(to)) => {
            nested(from, to, &DataType::LargeList)
        }
        (DataType::FixedSizeList(from, from_size), DataType::FixedSizeList(to, to_size))
            if from_size == to_size =>
        {
            nested(from, to, &|field| DataType::FixedSizeList(field, *to_size))
        }
        (DataType::Map(from, _), DataType::Map(to, sorted)) => {
            nested(from, to, &|field| DataType::Map(field, *sorted))
        }
        (DataType::Struct(from), DataType::Struct(to))
            if struct_names_same_unique_set(from, to) =>
        {
            let by_name = struct_fields_by_name(to, from, has_unique_field_names(to));
            let fields = to
                .iter()
                .enumerate()
                .map(|(idx, to_field)| {
                    let from_field = match &by_name {
                        Some(map) => *map.get(to_field.name().as_str())?,
                        None => from.get(idx)?,
                    };
                    let NestedSessionCastTypes {
                        timestamp_ntz,
                        converted,
                        timestamp_is_target,
                    } = nested_session_cast_types_inner(
                        from_field.data_type(),
                        to_field.data_type(),
                        timezone,
                        convert_dates,
                    )?;
                    Some((
                        with_type(to_field, timestamp_ntz),
                        converted,
                        timestamp_is_target,
                    ))
                })
                .collect::<Option<Vec<_>>>()?;
            let converted = fields.iter().any(|(_, converted, _)| *converted);
            let timestamp_is_target = fields.iter().all(|(_, _, is_target)| *is_target);
            Some(NestedSessionCastTypes {
                timestamp_ntz: DataType::Struct(fields.into_iter().map(|(f, _, _)| f).collect()),
                converted,
                timestamp_is_target,
            })
        }
        (_, to) if !has_timestamp_ntz(to) && all_nested_structs_coercible_by_name(from, to) => {
            Some(NestedSessionCastTypes {
                timestamp_ntz: to.clone(),
                converted: false,
                timestamp_is_target: true,
            })
        }
        _ => None,
    }
}

fn cast_or_try_cast(expr: Expr, data_type: DataType, is_try: bool) -> Expr {
    if is_try {
        try_cast(expr, data_type)
    } else {
        cast(expr, data_type)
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
