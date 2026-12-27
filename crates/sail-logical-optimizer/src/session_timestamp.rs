// SPDX-License-Identifier: Apache-2.0

//! Spark's casts between TIMESTAMP_NTZ and TIMESTAMP, which use the session time zone.

use std::cell::{Cell, OnceCell};
use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::functions::core::expr_fn::get_field;
use datafusion::functions_nested::expr_fn::make_array;
use datafusion::optimizer::simplify_expressions::{ExprSimplifier, SimplifyContext};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, Result, ScalarValue};
use datafusion_expr::expr::{Cast, HigherOrderFunction, InList, Lambda, LambdaVariable, TryCast};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::utils::merge_schema;
use datafusion_expr::{
    BinaryExpr, Expr, ExprSchemable, HigherOrderUDF, LogicalPlan, Operator, ScalarUDF, Volatility,
    cast, lit, try_cast,
};
use sail_common::datetime::calendar::MICROS_PER_DAY;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::session::time_zone::session_time_zone;
use sail_common_datafusion::time_truncate::truncate_time_expr_if_needed;
use sail_common_datafusion::utils::datetime::arrow_timezone_label;
use sail_function::scalar::array::array_transform::ArrayTransform;
use sail_function::scalar::collection::element::array_element;
use sail_function::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use sail_function::scalar::datetime::convert_tz::{ConvertTz, has_timestamp_ntz};
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::{
    cast_timestamp_ltz_to_ntz_with_unit, cast_timestamp_ltz_to_time,
};
use sail_function::scalar::map::transform_keys::TransformKeys;
use sail_function::scalar::map::transform_values::TransformValues;
use sail_function::scalar::r#struct::struct_rename::StructRename;
use sail_function::scalar::r#struct::update_struct_field::UpdateStructField;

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
        next_lambda_id: Cell::new(0),
    };
    let transformed = plan.transform_up_with_subqueries(|plan| {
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
    })?;
    if transformed.transformed && rewriter.next_lambda_id.get() > 0 {
        Ok(transformed.data.resolve_lambda_variables()?.data)
    } else {
        Ok(transformed.data)
    }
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
    /// Monotonic counter so synthesized higher-order lambda parameters never collide.
    next_lambda_id: Cell<usize>,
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
            // Scalar functions may acquire string casts during type coercion, after the Spark
            // resolver has handled explicit casts. Render their timestamps in the same zone.
            Expr::Cast(Cast { expr: value, field })
            | Expr::TryCast(TryCast { expr: value, field })
                if field.data_type().is_string() && has_timestamp(&value.get_type(schema)?) =>
            {
                let value = value.transform_down(|e| self.rewrite(e, schema))?.data;
                let timezone = Some(Arc::from(self.session_timezone));
                let udf = match field.data_type() {
                    DataType::LargeUtf8 => {
                        ScalarUDF::from(ToLargeUtf8::new().with_timezone(timezone))
                    }
                    DataType::Utf8View => {
                        ScalarUDF::from(ToUtf8View::new().with_timezone(timezone))
                    }
                    _ => ScalarUDF::from(ToUtf8::new().with_timezone(timezone)),
                };
                Ok(Transformed::new(
                    udf.call(vec![value]),
                    true,
                    TreeNodeRecursion::Jump,
                ))
            }
            Expr::TryCast(TryCast { expr: value, field }) => {
                let Transformed {
                    data: value,
                    transformed,
                    ..
                } = value.transform_down(|e| self.rewrite(e, schema))?;
                let source_field = value.to_field(schema)?.1;
                if self.has_session_cast(source_field.data_type(), field.data_type(), false) {
                    let rewritten =
                        self.rewrite_cast_expr(value, &source_field, &field, schema, true, false)?;
                    Ok(Transformed::new(rewritten, true, TreeNodeRecursion::Jump))
                } else {
                    Ok(Transformed::new(
                        Expr::TryCast(TryCast {
                            expr: Box::new(value),
                            field,
                        }),
                        transformed,
                        TreeNodeRecursion::Jump,
                    ))
                }
            }
            Expr::Cast(Cast { expr: value, field }) => {
                let Transformed {
                    data: value,
                    transformed,
                    ..
                } = value.transform_down(|e| self.rewrite(e, schema))?;
                let source_field = value.to_field(schema)?.1;
                if self.has_session_cast(source_field.data_type(), field.data_type(), false) {
                    let rewritten =
                        self.rewrite_cast_expr(value, &source_field, &field, schema, false, false)?;
                    Ok(Transformed::new(rewritten, true, TreeNodeRecursion::Jump))
                } else {
                    Ok(Transformed::new(
                        Expr::Cast(Cast {
                            expr: Box::new(value),
                            field,
                        }),
                        transformed,
                        TreeNodeRecursion::Jump,
                    ))
                }
            }
            expr => Ok(Transformed::no(expr)),
        }
    }

    fn next_lambda_param(&self) -> String {
        let id = self.next_lambda_id.get();
        self.next_lambda_id.set(id.saturating_add(1));
        format!("__sail_tz_{id}")
    }

    fn leaf_needs_session_cast(&self, from: &DataType, to: &DataType, nested: bool) -> bool {
        match (from, to) {
            (DataType::Dictionary(_, inner), to) => self.leaf_needs_session_cast(inner, to, nested),
            (DataType::RunEndEncoded(_, field), to) => {
                self.leaf_needs_session_cast(field.data_type(), to, nested)
            }
            (DataType::Timestamp(_, None), DataType::Timestamp(_, Some(label))) => {
                self.converts && label.as_ref() == self.timezone
            }
            (DataType::Date32 | DataType::Date64, DataType::Timestamp(_, Some(label))) => {
                self.is_non_arrow_zone && label.as_ref() == self.timezone
            }
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Timestamp(_, Some(label)),
            ) => label.as_ref() == self.timezone,
            (DataType::Timestamp(_, Some(label)), DataType::Date32 | DataType::Date64) => {
                self.is_non_arrow_zone || label.as_ref() != self.timezone
            }
            // Top-level LTZ -> NTZ / TIME / STRING casts are already lowered by the resolver
            // and `session_wall_clock` (which intentionally emit a raw `CAST(ltz AS Timestamp(_, None))`
            // inside `ConvertTz`). Only unlowered leaves inside container casts need rewriting here.
            (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, None)) if nested => {
                self.converts
            }
            (DataType::Timestamp(_, Some(label)), DataType::Time32(_) | DataType::Time64(_))
                if nested =>
            {
                self.converts || label.as_ref() != self.timezone
            }
            (
                DataType::Timestamp(_, Some(_)),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            ) if nested => true,
            _ => false,
        }
    }

    fn has_session_cast(&self, from: &DataType, to: &DataType, nested: bool) -> bool {
        if self.leaf_needs_session_cast(from, to, nested) {
            return true;
        }
        match (from, to) {
            (DataType::Dictionary(_, inner), to) => self.has_session_cast(inner, to, nested),
            (DataType::RunEndEncoded(_, field), to) => {
                self.has_session_cast(field.data_type(), to, nested)
            }
            (DataType::FixedSizeList(a, sa), DataType::FixedSizeList(b, sb)) => {
                sa == sb && self.has_session_cast(a.data_type(), b.data_type(), true)
            }
            (from_list, to_list)
                if let (Some(a), Some(b)) =
                    (list_element_field(from_list), list_element_field(to_list)) =>
            {
                self.has_session_cast(a.data_type(), b.data_type(), true)
            }
            (DataType::Struct(a), DataType::Struct(b)) if a.len() == b.len() => a
                .iter()
                .zip(b.iter())
                .any(|(fa, fb)| self.has_session_cast(fa.data_type(), fb.data_type(), true)),
            (DataType::Map(a, _), DataType::Map(b, _)) => {
                let (DataType::Struct(fa), DataType::Struct(fb)) = (a.data_type(), b.data_type())
                else {
                    return false;
                };
                let ([fa_key, fa_val], [fb_key, fb_val]) = (fa.as_ref(), fb.as_ref()) else {
                    return false;
                };
                self.has_session_cast(fa_key.data_type(), fb_key.data_type(), true)
                    || self.has_session_cast(fa_val.data_type(), fb_val.data_type(), true)
            }
            _ => false,
        }
    }

    /// Fast vectorized path when every session-dependent leaf inside a nested container is a
    /// `TIMESTAMP_NTZ -> TIMESTAMP` (or `DATE -> TIMESTAMP` under `is_non_arrow_zone`) conversion
    /// and no other leaf produces `TIMESTAMP_NTZ`, allowing a single `ConvertTz` call over the
    /// container without higher-order lambdas or per-field extraction.
    fn nested_convert_tz_input_type(
        &self,
        from: &DataType,
        to: &DataType,
    ) -> Option<(DataType, bool, bool)> {
        if !self.converts {
            return None;
        }
        let with_type = |field: &FieldRef, data_type: DataType| {
            Arc::new(field.as_ref().clone().with_data_type(data_type))
        };
        let nested = |from: &FieldRef, to: &FieldRef, wrap: &dyn Fn(FieldRef) -> DataType| {
            let (ntz_type, converted, is_target) =
                self.nested_convert_tz_input_type(from.data_type(), to.data_type())?;
            Some((wrap(with_type(to, ntz_type)), converted, is_target))
        };
        match (from, to) {
            (DataType::Timestamp(_, None), DataType::Timestamp(unit, Some(label)))
                if label.as_ref() == self.timezone =>
            {
                Some((
                    DataType::Timestamp(TimeUnit::Microsecond, None),
                    true,
                    *unit == TimeUnit::Microsecond,
                ))
            }
            (DataType::Date32 | DataType::Date64, DataType::Timestamp(unit, Some(label)))
                if self.is_non_arrow_zone && label.as_ref() == self.timezone =>
            {
                Some((
                    DataType::Timestamp(TimeUnit::Microsecond, None),
                    true,
                    *unit == TimeUnit::Microsecond,
                ))
            }
            (DataType::List(a), DataType::List(b)) => nested(a, b, &DataType::List),
            (DataType::LargeList(a), DataType::LargeList(b)) => nested(a, b, &DataType::LargeList),
            (DataType::FixedSizeList(a, sa), DataType::FixedSizeList(b, sb)) if sa == sb => {
                nested(a, b, &|field| DataType::FixedSizeList(field, *sa))
            }
            (DataType::Map(a, _), DataType::Map(b, sorted)) => {
                nested(a, b, &|field| DataType::Map(field, *sorted))
            }
            (DataType::Struct(a), DataType::Struct(b)) => {
                if a.len() != b.len() || !struct_names_aligned_and_unique(a, b) {
                    return None;
                }
                let fields = a
                    .iter()
                    .zip(b.iter())
                    .map(|(fa, fb)| {
                        let (ntz, converted, is_target) =
                            self.nested_convert_tz_input_type(fa.data_type(), fb.data_type())?;
                        Some((with_type(fb, ntz), converted, is_target))
                    })
                    .collect::<Option<Vec<_>>>()?;
                let converted = fields.iter().any(|(_, c, _)| *c);
                let is_target = fields.iter().all(|(_, _, t)| *t);
                let struct_fields: Fields = fields.into_iter().map(|(f, _, _)| f).collect();
                Some((DataType::Struct(struct_fields), converted, is_target))
            }
            (from_leaf, to_leaf)
                if has_timestamp_ntz(to_leaf)
                    || self.has_session_cast(from_leaf, to_leaf, true)
                    || !all_nested_structs_aligned_and_unique(from_leaf, to_leaf) =>
            {
                None
            }
            (_, to_leaf) => Some((to_leaf.clone(), false, true)),
        }
    }

    fn rewrite_cast_expr(
        &self,
        value: Expr,
        source_field: &FieldRef,
        target_field: &FieldRef,
        schema: &DFSchema,
        is_try: bool,
        nested: bool,
    ) -> Result<Expr> {
        if target_field.data_type().is_nested()
            && let Some((ntz_type, true, timestamp_is_target)) = self
                .nested_convert_tz_input_type(source_field.data_type(), target_field.data_type())
        {
            let instant = self.session_timestamp(
                cast_or_try_cast(value, ntz_type, is_try),
                &Arc::from(self.timezone),
                is_try,
            );
            return Ok(
                if timestamp_is_target && target_field.metadata().is_empty() {
                    instant
                } else {
                    cast_or_try_cast_field(instant, Arc::clone(target_field), is_try)
                },
            );
        }

        match source_field.data_type() {
            DataType::Dictionary(_, inner)
                if self.has_session_cast(inner, target_field.data_type(), nested) =>
            {
                let unpacked_field = Arc::new(
                    source_field
                        .as_ref()
                        .clone()
                        .with_data_type((**inner).clone()),
                );
                let unpacked = cast(value, (**inner).clone());
                return self.rewrite_cast_expr(
                    unpacked,
                    &unpacked_field,
                    target_field,
                    schema,
                    is_try,
                    nested,
                );
            }
            DataType::RunEndEncoded(_, inner_field)
                if self.has_session_cast(
                    inner_field.data_type(),
                    target_field.data_type(),
                    nested,
                ) =>
            {
                let unpacked_dt = inner_field.data_type().clone();
                let unpacked_field =
                    Arc::new(sail_common_datafusion::metadata::coerced_type_field(
                        &Field::new(source_field.name(), unpacked_dt, source_field.is_nullable()),
                        &[source_field.as_ref()],
                    )?);
                let unpacked = sail_common_datafusion::metadata::cast_expr_to_field(
                    value,
                    source_field.as_ref(),
                    unpacked_field.as_ref(),
                );
                return self.rewrite_cast_expr(
                    unpacked,
                    &unpacked_field,
                    target_field,
                    schema,
                    is_try,
                    nested,
                );
            }
            _ => {}
        }

        match (source_field.data_type(), target_field.data_type()) {
            (DataType::Timestamp(_, None), DataType::Timestamp(unit, Some(label)))
                if self.converts && label.as_ref() == self.timezone =>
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
                Ok(
                    if *unit == TimeUnit::Microsecond && target_field.metadata().is_empty() {
                        instant
                    } else {
                        cast_or_try_cast_field(instant, Arc::clone(target_field), is_try)
                    },
                )
            }
            (DataType::Date32 | DataType::Date64, DataType::Timestamp(unit, Some(label)))
                if self.is_non_arrow_zone && label.as_ref() == self.timezone =>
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
                Ok(
                    if *unit == TimeUnit::Microsecond && target_field.metadata().is_empty() {
                        instant
                    } else {
                        cast_or_try_cast_field(instant, Arc::clone(target_field), is_try)
                    },
                )
            }
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Timestamp(unit, Some(label)),
            ) if label.as_ref() == self.timezone => {
                let ansi_mode = self.config.execution.enable_ansi_mode;
                let udf = ScalarUDF::from(Timestamp::try_new(
                    Some(Arc::from(self.session_timezone)),
                    ansi_mode,
                    is_try,
                )?);
                let instant = udf.call(vec![value]);
                let leaf_target = if (!ansi_mode || is_try) && !target_field.is_nullable() {
                    Arc::new(target_field.as_ref().clone().with_nullable(true))
                } else {
                    Arc::clone(target_field)
                };
                Ok(
                    if *unit == TimeUnit::Microsecond && leaf_target.metadata().is_empty() {
                        instant
                    } else {
                        cast_or_try_cast_field(instant, leaf_target, is_try)
                    },
                )
            }
            (DataType::Timestamp(from_unit, Some(_)), DataType::Timestamp(target_unit, None))
                if nested && self.converts =>
            {
                let wall_unit = match (from_unit, target_unit) {
                    (TimeUnit::Nanosecond, _) | (_, TimeUnit::Nanosecond) => TimeUnit::Nanosecond,
                    _ => TimeUnit::Microsecond,
                };
                let local = cast_timestamp_ltz_to_ntz_with_unit(
                    value,
                    wall_unit,
                    self.session_timezone,
                    is_try,
                );
                Ok(
                    if *target_unit == wall_unit && target_field.metadata().is_empty() {
                        local
                    } else {
                        cast_or_try_cast_field(local, Arc::clone(target_field), is_try)
                    },
                )
            }
            (
                DataType::Timestamp(from_unit, Some(from_label)),
                DataType::Date32 | DataType::Date64,
            ) if self.is_non_arrow_zone || from_label.as_ref() != self.timezone => {
                if self.is_non_arrow_zone {
                    let date32 = ScalarUDF::from(Date::new(is_try))
                        .call(vec![value, lit(self.session_timezone)]);
                    Ok(
                        if *target_field.data_type() == DataType::Date32
                            && target_field.metadata().is_empty()
                        {
                            date32
                        } else {
                            cast_or_try_cast_field(date32, Arc::clone(target_field), is_try)
                        },
                    )
                } else {
                    // Spark takes the date in the session time zone, whatever zone labels the
                    // values. Arrow takes it in the zone of the label, which keeps the instants.
                    let relabeled = cast(
                        value,
                        DataType::Timestamp(*from_unit, Some(Arc::from(self.timezone))),
                    );
                    Ok(cast_or_try_cast_field(
                        relabeled,
                        Arc::clone(target_field),
                        is_try,
                    ))
                }
            }
            (
                DataType::Timestamp(from_unit, Some(from_label)),
                DataType::Time32(_) | DataType::Time64(_),
            ) if nested && (self.converts || from_label.as_ref() != self.timezone) => {
                let time_expr = cast_timestamp_ltz_to_time(
                    value,
                    *from_unit,
                    target_field.data_type().clone(),
                    self.session_timezone,
                    is_try,
                );
                let truncated = truncate_time_expr_if_needed(
                    time_expr,
                    Some(source_field.as_ref()),
                    target_field.as_ref(),
                );
                align_container_field(truncated, target_field, schema, is_try)
            }
            (
                DataType::Timestamp(_, Some(_)),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            ) if nested => {
                let timezone = Some(Arc::from(self.session_timezone));
                let udf = match target_field.data_type() {
                    DataType::LargeUtf8 => {
                        ScalarUDF::from(ToLargeUtf8::new().with_timezone(timezone))
                    }
                    DataType::Utf8View => {
                        ScalarUDF::from(ToUtf8View::new().with_timezone(timezone))
                    }
                    _ => ScalarUDF::from(ToUtf8::new().with_timezone(timezone)),
                };
                align_container_field(udf.call(vec![value]), target_field, schema, is_try)
            }
            (from_list, to_list)
                if let (Some(from_elem), Some(to_elem)) =
                    (list_element_field(from_list), list_element_field(to_list)) =>
            {
                let list_input = match from_list {
                    DataType::List(_) | DataType::LargeList(_) => value,
                    DataType::LargeListView(f) => cast(value, DataType::LargeList(Arc::clone(f))),
                    DataType::FixedSizeList(f, _) | DataType::ListView(f) => {
                        cast(value, DataType::List(Arc::clone(f)))
                    }
                    _ => value,
                };
                let param = self.next_lambda_param();
                let elem_var = Expr::LambdaVariable(LambdaVariable::new(
                    param.clone(),
                    Some(Arc::clone(from_elem)),
                ));
                let body =
                    self.rewrite_cast_expr(elem_var, from_elem, to_elem, schema, is_try, true)?;
                let lambda = Expr::Lambda(Lambda::new(vec![param], body));
                let udf = Arc::new(HigherOrderUDF::new_from_impl(ArrayTransform::new()));
                let transformed = Expr::HigherOrderFunction(HigherOrderFunction::new(
                    udf,
                    vec![list_input, lambda],
                ));
                align_container_field(transformed, target_field, schema, is_try)
            }
            (DataType::Map(from_entries, _), DataType::Map(to_entries, _)) => {
                let (DataType::Struct(from_kv), DataType::Struct(to_kv)) =
                    (from_entries.data_type(), to_entries.data_type())
                else {
                    return Ok(cast_or_try_cast_field(
                        value,
                        Arc::clone(target_field),
                        is_try,
                    ));
                };
                let ([from_key, from_val], [to_key, to_val]) = (from_kv.as_ref(), to_kv.as_ref())
                else {
                    return Ok(cast_or_try_cast_field(
                        value,
                        Arc::clone(target_field),
                        is_try,
                    ));
                };
                let mut map_expr = value;
                if self.has_session_cast(from_key.data_type(), to_key.data_type(), true) {
                    let key_param = self.next_lambda_param();
                    let val_param = self.next_lambda_param();
                    let key_var = Expr::LambdaVariable(LambdaVariable::new(
                        key_param.clone(),
                        Some(Arc::clone(from_key)),
                    ));
                    let key_body =
                        self.rewrite_cast_expr(key_var, from_key, to_key, schema, is_try, true)?;
                    let lambda = Expr::Lambda(Lambda::new(vec![key_param, val_param], key_body));
                    let udf = Arc::new(HigherOrderUDF::new_from_impl(
                        TransformKeys::new_preserving_duplicates(),
                    ));
                    map_expr = Expr::HigherOrderFunction(HigherOrderFunction::new(
                        udf,
                        vec![map_expr, lambda],
                    ));
                }
                if self.has_session_cast(from_val.data_type(), to_val.data_type(), true) {
                    let key_param = self.next_lambda_param();
                    let val_param = self.next_lambda_param();
                    let val_var = Expr::LambdaVariable(LambdaVariable::new(
                        val_param.clone(),
                        Some(Arc::clone(from_val)),
                    ));
                    let val_body =
                        self.rewrite_cast_expr(val_var, from_val, to_val, schema, is_try, true)?;
                    let lambda = Expr::Lambda(Lambda::new(vec![key_param, val_param], val_body));
                    let udf = Arc::new(HigherOrderUDF::new_from_impl(TransformValues::new()));
                    map_expr = Expr::HigherOrderFunction(HigherOrderFunction::new(
                        udf,
                        vec![map_expr, lambda],
                    ));
                }
                align_container_field(map_expr, target_field, schema, is_try)
            }
            (DataType::Struct(from_fields), DataType::Struct(to_fields))
                if from_fields.len() == to_fields.len() =>
            {
                if !struct_names_aligned_and_unique(from_fields, to_fields) {
                    let work_names = (0..from_fields.len())
                        .map(|i| format!("__sail_tz_field_{i}"))
                        .collect::<Vec<_>>();
                    let renamed_from_fields: Fields = from_fields
                        .iter()
                        .zip(&work_names)
                        .map(|(f, name)| Arc::new(f.as_ref().clone().with_name(name)))
                        .collect();
                    let renamed_source_field = Arc::new(
                        source_field
                            .as_ref()
                            .clone()
                            .with_data_type(DataType::Struct(renamed_from_fields)),
                    );
                    let work_to_fields: Fields = to_fields
                        .iter()
                        .zip(&work_names)
                        .map(|(f, name)| Arc::new(f.as_ref().clone().with_name(name)))
                        .collect();
                    let work_target_field = Arc::new(Field::new(
                        target_field.name(),
                        DataType::Struct(work_to_fields),
                        target_field.is_nullable(),
                    ));
                    let renamed = ScalarUDF::from(StructRename::new(
                        renamed_source_field.data_type().clone(),
                    ))
                    .call(vec![value]);
                    let converted = self.rewrite_cast_expr(
                        renamed,
                        &renamed_source_field,
                        &work_target_field,
                        schema,
                        is_try,
                        true,
                    )?;
                    let restored =
                        ScalarUDF::from(StructRename::new(target_field.data_type().clone()))
                            .call(vec![converted]);
                    return align_container_field(restored, target_field, schema, is_try);
                }
                if !is_single_eval_atomic(&value) {
                    let list_input = make_array(vec![value]);
                    let elem_field = Arc::new(
                        source_field
                            .as_ref()
                            .clone()
                            .with_name(Field::LIST_FIELD_DEFAULT_NAME)
                            .with_nullable(true),
                    );
                    let param = self.next_lambda_param();
                    let elem_var = Expr::LambdaVariable(LambdaVariable::new(
                        param.clone(),
                        Some(Arc::clone(&elem_field)),
                    ));
                    let body = self.rewrite_cast_expr(
                        elem_var,
                        &elem_field,
                        target_field,
                        schema,
                        is_try,
                        true,
                    )?;
                    let lambda = Expr::Lambda(Lambda::new(vec![param], body));
                    let udf = Arc::new(HigherOrderUDF::new_from_impl(ArrayTransform::new()));
                    let transformed = Expr::HigherOrderFunction(HigherOrderFunction::new(
                        udf,
                        vec![list_input, lambda],
                    ));
                    let extracted = array_element(transformed, lit(1_i64));
                    return align_container_field(extracted, target_field, schema, is_try);
                }
                let mut acc = value.clone();
                for (from_f, to_f) in from_fields.iter().zip(to_fields.iter()) {
                    if self.has_session_cast(from_f.data_type(), to_f.data_type(), true) {
                        let extracted = get_field(value.clone(), from_f.name().as_str());
                        let converted =
                            self.rewrite_cast_expr(extracted, from_f, to_f, schema, is_try, true)?;
                        acc = ScalarUDF::from(UpdateStructField::new(vec![from_f.name().clone()]))
                            .call(vec![acc, converted]);
                    } else if from_f.data_type() != to_f.data_type()
                        || from_f.metadata() != to_f.metadata()
                    {
                        let extracted = get_field(value.clone(), from_f.name().as_str());
                        let converted = cast_nested_positionally_field(
                            extracted,
                            from_f.data_type(),
                            Arc::clone(to_f),
                            is_try,
                        );
                        acc = ScalarUDF::from(UpdateStructField::new(vec![from_f.name().clone()]))
                            .call(vec![acc, converted]);
                    }
                }
                align_container_field(acc, target_field, schema, is_try)
            }
            _ => Ok(cast_nested_positionally_field(
                value,
                source_field.data_type(),
                Arc::clone(target_field),
                is_try,
            )),
        }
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

/// Whether `expr` is already an atomic value reference or constant literal that can be read
/// multiple times without re-evaluating compound or volatile subexpressions.
fn is_single_eval_atomic(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Column(_)
            | Expr::OuterReferenceColumn(..)
            | Expr::LambdaVariable(_)
            | Expr::Literal(..)
    )
}

/// Whether the plan node has a cast whose target type may depend on the session time zone.
fn has_timestamp_cast(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply_expressions(|expr| {
        expr.apply(|expr| {
            found = matches!(
                expr,
                Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. })
                    if may_be_session_cast_target(field.data_type())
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

/// Whether the type is or contains any target type that `convert_session_timestamp_casts` rewrites
/// (`TIMESTAMP`, `TIMESTAMP_NTZ`, `DATE`, `TIME`, or `STRING`).
fn may_be_session_cast_target(data_type: &DataType) -> bool {
    match data_type {
        DataType::Timestamp(_, _)
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View => true,
        DataType::Dictionary(_, inner) => may_be_session_cast_target(inner),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => may_be_session_cast_target(field.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| may_be_session_cast_target(field.data_type())),
        _ => false,
    }
}

fn struct_names_aligned_and_unique(from_fields: &Fields, to_fields: &Fields) -> bool {
    let mut seen = HashSet::with_capacity(from_fields.len());
    from_fields
        .iter()
        .zip(to_fields.iter())
        .all(|(f, t)| f.name() == t.name() && seen.insert(f.name().as_str()))
}

fn list_element_field(data_type: &DataType) -> Option<&FieldRef> {
    match data_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field) => Some(field),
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

fn all_nested_structs_aligned_and_unique(from: &DataType, to: &DataType) -> bool {
    match (
        sail_common_datafusion::data_type::unwrap_dictionary_and_ree(from),
        sail_common_datafusion::data_type::unwrap_dictionary_and_ree(to),
    ) {
        (DataType::Struct(a), DataType::Struct(b)) => {
            a.len() == b.len()
                && struct_names_aligned_and_unique(a, b)
                && a.iter().zip(b.iter()).all(|(fa, fb)| {
                    all_nested_structs_aligned_and_unique(fa.data_type(), fb.data_type())
                })
        }
        (DataType::Struct(_), _) | (_, DataType::Struct(_)) => false,
        (from_list, to_list)
            if let (Some(a), Some(b)) =
                (list_element_field(from_list), list_element_field(to_list)) =>
        {
            all_nested_structs_aligned_and_unique(a.data_type(), b.data_type())
        }
        (DataType::Map(a, _), DataType::Map(b, _)) => {
            all_nested_structs_aligned_and_unique(a.data_type(), b.data_type())
        }
        _ => true,
    }
}

fn unique_struct_field_names(data_type: &DataType) -> DataType {
    let nested = |field: &FieldRef| {
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(unique_struct_field_names(field.data_type())),
        )
    };
    match data_type {
        DataType::Struct(fields) => {
            let mut names = HashSet::with_capacity(fields.len());
            let duplicate = fields.iter().any(|f| !names.insert(f.name().as_str()));
            DataType::Struct(
                fields
                    .iter()
                    .enumerate()
                    .map(|(idx, field)| {
                        let field = nested(field);
                        if duplicate {
                            Arc::new(
                                field
                                    .as_ref()
                                    .clone()
                                    .with_name(format!("__sail_tz_cast_{idx}")),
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
        DataType::Dictionary(key, val) => {
            DataType::Dictionary(key.clone(), Box::new(unique_struct_field_names(val)))
        }
        DataType::RunEndEncoded(run_ends, values) => {
            DataType::RunEndEncoded(Arc::clone(run_ends), nested(values))
        }
        _ => data_type.clone(),
    }
}

fn build_rename_target_type(from: &DataType, to: &DataType) -> DataType {
    let rebuild_child = |src: &FieldRef, tgt: &FieldRef| {
        Arc::new(
            Field::new(
                tgt.name(),
                build_rename_target_type(src.data_type(), tgt.data_type()),
                src.is_nullable(),
            )
            .with_metadata(src.metadata().clone()),
        )
    };
    match (from, to) {
        (DataType::Dictionary(k, src_val), DataType::Dictionary(_, tgt_val)) => {
            DataType::Dictionary(
                k.clone(),
                Box::new(build_rename_target_type(src_val, tgt_val)),
            )
        }
        (DataType::Dictionary(k, src_val), tgt) => {
            DataType::Dictionary(k.clone(), Box::new(build_rename_target_type(src_val, tgt)))
        }
        (DataType::RunEndEncoded(re, src_val), DataType::RunEndEncoded(_, tgt_val)) => {
            DataType::RunEndEncoded(Arc::clone(re), rebuild_child(src_val, tgt_val))
        }
        (DataType::RunEndEncoded(re, src_val), tgt) => DataType::RunEndEncoded(
            Arc::clone(re),
            Arc::new(
                src_val
                    .as_ref()
                    .clone()
                    .with_data_type(build_rename_target_type(src_val.data_type(), tgt)),
            ),
        ),
        (DataType::Struct(src_fields), DataType::Struct(tgt_fields))
            if src_fields.len() == tgt_fields.len() =>
        {
            DataType::Struct(
                src_fields
                    .iter()
                    .zip(tgt_fields.iter())
                    .map(|(src, tgt)| rebuild_child(src, tgt))
                    .collect(),
            )
        }
        (DataType::List(src), to_list) if let Some(tgt) = list_element_field(to_list) => {
            DataType::List(rebuild_child(src, tgt))
        }
        (DataType::LargeList(src), to_list) if let Some(tgt) = list_element_field(to_list) => {
            DataType::LargeList(rebuild_child(src, tgt))
        }
        (DataType::FixedSizeList(src, sa), to_list)
            if let Some(tgt) = list_element_field(to_list) =>
        {
            DataType::FixedSizeList(rebuild_child(src, tgt), *sa)
        }
        (DataType::ListView(src), to_list) if let Some(tgt) = list_element_field(to_list) => {
            DataType::ListView(rebuild_child(src, tgt))
        }
        (DataType::LargeListView(src), to_list) if let Some(tgt) = list_element_field(to_list) => {
            DataType::LargeListView(rebuild_child(src, tgt))
        }
        (DataType::Map(src, sorted), DataType::Map(tgt, _)) => {
            DataType::Map(rebuild_child(src, tgt), *sorted)
        }
        _ => from.clone(),
    }
}

fn cast_nested_positionally_field(
    expr: Expr,
    from: &DataType,
    target_field: FieldRef,
    is_try: bool,
) -> Expr {
    let to = target_field.data_type();
    if all_nested_structs_aligned_and_unique(from, to) {
        return cast_or_try_cast_field(expr, target_field, is_try);
    }
    let unique_to = unique_struct_field_names(to);
    let renamed_type = build_rename_target_type(from, &unique_to);
    let prepare_for_cast = &unique_to != to && renamed_type != unique_to;
    let renamed = if &renamed_type != from || prepare_for_cast {
        let args = if prepare_for_cast {
            vec![expr, lit(true)]
        } else {
            vec![expr]
        };
        ScalarUDF::from(StructRename::new(renamed_type.clone())).call(args)
    } else {
        expr
    };
    let unique_target_field = if &unique_to == to {
        Arc::clone(&target_field)
    } else {
        Arc::new(
            target_field
                .as_ref()
                .clone()
                .with_data_type(unique_to.clone()),
        )
    };
    let converted = if renamed_type == unique_to && target_field.metadata().is_empty() {
        renamed
    } else {
        cast_or_try_cast_field(renamed, unique_target_field, is_try)
    };
    if &unique_to != to {
        let restored = ScalarUDF::from(StructRename::new(to.clone())).call(vec![converted]);
        if target_field.metadata().is_empty() {
            restored
        } else {
            cast_or_try_cast_field(restored, target_field, is_try)
        }
    } else {
        converted
    }
}

fn align_container_field(
    expr: Expr,
    target_field: &FieldRef,
    schema: &DFSchema,
    is_try: bool,
) -> Result<Expr> {
    let current_field = expr.to_field(schema)?.1;
    if current_field.data_type() == target_field.data_type()
        && current_field.metadata() == target_field.metadata()
    {
        Ok(expr)
    } else {
        Ok(cast_nested_positionally_field(
            expr,
            current_field.data_type(),
            Arc::clone(target_field),
            is_try,
        ))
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
