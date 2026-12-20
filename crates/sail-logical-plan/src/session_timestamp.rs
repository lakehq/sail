// SPDX-License-Identifier: Apache-2.0

//! Session-aware rewriting of implicit and standalone temporal casts, binary/IN comparisons,
//! and finite-offset temporal `RANGE` window `ORDER BY` expressions.

use std::cell::OnceCell;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef, IntervalUnit, TimeUnit};
use datafusion::catalog::Session;
use datafusion::common::config::ConfigOptions;
use datafusion::logical_expr::simplify::SimplifyContextBuilder;
use datafusion::optimizer::simplify_expressions::{ExprSimplifier, SimplifyContext};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DFSchema, DFSchemaRef, Result, ScalarValue};
use datafusion_expr::expr::{Cast, InList, ScalarFunction, TryCast};
use datafusion_expr::{
    BinaryExpr, Expr, ExprSchemable, Operator, ScalarUDF, Volatility, WindowFrame,
    WindowFrameBound, WindowFrameUnits, cast, is_not_true, is_true, lit,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::array::record_batch::normalize_field_timestamps_to_utc;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::metadata::{coerce_nested_type, field_spark_interval_metadata};
use sail_common_datafusion::session::time_zone::SparkSessionTimeZone;
use sail_common_datafusion::type_coercion::binary_type_coercion::type_union_coercion;
use sail_function::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use sail_function::scalar::datetime::convert_tz::{
    bijective_monotone_local_ticks, date_utc_bounds_ticks, is_offset_stable_36h,
};
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::interval::{
    CalendarInterval, DayTimeInterval, YearMonthInterval,
};
use sail_function::scalar::datetime::time::{Time, time_precision_for_data_type};
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::{
    ContainerTemporalCast, TimestampUnitDownscale, cast_timestamp_ltz_to_ntz,
    cast_timestamp_ntz_to_ltz,
};
use sail_function::scalar::datetime::timestamp_range_order::TimestampRangeOrder;

fn unit_rank(unit: TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

/// Rescales a timestamp expression from `from_unit` to `to_unit`, using
/// [`TimestampUnitDownscale`] (Euclidean floor division) when narrowing precision and Arrow
/// `Cast` / `TryCast` when widening precision.
pub fn rescale_timestamp_expr(
    expr: Expr,
    from_unit: TimeUnit,
    to_unit: TimeUnit,
    target_is_ltz: bool,
    is_try: bool,
) -> Expr {
    if from_unit == to_unit {
        return expr;
    }
    if unit_rank(from_unit) > unit_rank(to_unit) {
        ScalarUDF::from(TimestampUnitDownscale::new(to_unit, target_is_ltz)).call(vec![expr])
    } else {
        let target_dt = DataType::Timestamp(to_unit, target_is_ltz.then(|| Arc::from("UTC")));
        if is_try {
            Expr::TryCast(TryCast::new(Box::new(expr), target_dt))
        } else {
            cast(expr, target_dt)
        }
    }
}

/// Converts a timestamp expression across `TIMESTAMP_NTZ <-> TIMESTAMP_LTZ` in `session_timezone`
/// and rescales from `from_unit` to `to_unit`.
pub fn cast_timestamp_tz_and_unit<S: AsRef<str>>(
    expr: Expr,
    from_unit: TimeUnit,
    to_unit: TimeUnit,
    target_is_ltz: bool,
    session_timezone: S,
    is_try: bool,
) -> Expr {
    let converted = if target_is_ltz {
        let tz: Arc<str> = Arc::from(session_timezone.as_ref());
        cast_timestamp_ntz_to_ltz(expr, &tz, is_try)
    } else {
        cast_timestamp_ltz_to_ntz(expr, session_timezone.as_ref(), is_try)
    };
    rescale_timestamp_expr(converted, from_unit, to_unit, target_is_ltz, is_try)
}

/// Returns `true` when `dt` is or recursively contains a temporal, duration, or interval type
/// across all 10 Arrow container/encoding variants.
pub fn contains_temporal_or_interval_type(dt: &DataType) -> bool {
    match dt {
        DataType::Timestamp(_, _)
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Duration(_)
        | DataType::Interval(_) => true,
        DataType::Struct(fields) => fields
            .iter()
            .any(|f| contains_temporal_or_interval_type(f.data_type())),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _) => contains_temporal_or_interval_type(f.data_type()),
        DataType::Dictionary(_, v) => contains_temporal_or_interval_type(v),
        DataType::RunEndEncoded(_, f) => contains_temporal_or_interval_type(f.data_type()),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| contains_temporal_or_interval_type(f.data_type())),
        _ => false,
    }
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

fn is_any_container_or_encoded(dt: &DataType) -> bool {
    is_structural_container(dt)
        || matches!(
            dt,
            DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
        )
}

fn leaf_cast_requires_sail_temporal(src_leaf: &DataType, tgt_leaf: &DataType) -> bool {
    if src_leaf == tgt_leaf || matches!(src_leaf, DataType::Null) {
        return false;
    }
    match (src_leaf, tgt_leaf) {
        (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2)) => {
            tz1.is_some() != tz2.is_some() || unit_rank(*u1) > unit_rank(*u2)
        }
        (DataType::Date32, DataType::Timestamp(TimeUnit::Microsecond, None)) => false,
        (DataType::Date32, DataType::Timestamp(_, None)) => true,
        (DataType::Date64, DataType::Timestamp(_, None)) => true,
        (DataType::Date32 | DataType::Date64, DataType::Timestamp(_, Some(_))) => true,
        (DataType::Timestamp(_, _), DataType::Date32 | DataType::Date64) => true,
        (DataType::Date64, DataType::Date32) => true,
        (
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _),
            DataType::Time32(_) | DataType::Time64(_),
        ) => true,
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
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Interval(_)
            | DataType::Duration(_),
        ) => true,
        (DataType::Boolean, DataType::Timestamp(_, Some(_))) => true,
        (
            DataType::Timestamp(_, Some(_)) | DataType::Date32 | DataType::Date64,
            DataType::Boolean,
        ) => true,
        _ => false,
    }
}

/// Returns `true` when casting `src` to `tgt` involves at least one container leaf conversion
/// that requires Sail's [`ContainerTemporalCast`] semantics rather than pure Arrow `cast`.
pub fn container_cast_requires_sail_temporal(src: &DataType, tgt: &DataType) -> bool {
    if src == tgt || matches!(src, DataType::Null) {
        return false;
    }
    if let DataType::Dictionary(_, inner_src) = src {
        return container_cast_requires_sail_temporal(inner_src, tgt);
    }
    if let DataType::RunEndEncoded(_, inner_src) = src {
        return container_cast_requires_sail_temporal(inner_src.data_type(), tgt);
    }
    if let DataType::Dictionary(_, inner_tgt) = tgt {
        return container_cast_requires_sail_temporal(src, inner_tgt);
    }
    if let DataType::RunEndEncoded(_, inner_tgt) = tgt {
        return container_cast_requires_sail_temporal(src, inner_tgt.data_type());
    }

    match (src, tgt) {
        (DataType::Struct(sf), DataType::Struct(tf)) if sf.len() == tf.len() => sf
            .iter()
            .zip(tf.iter())
            .any(|(s, t)| container_cast_requires_sail_temporal(s.data_type(), t.data_type())),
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
        ) => container_cast_requires_sail_temporal(s.data_type(), t.data_type()),
        (DataType::Map(se, _), DataType::Map(te, _)) => {
            container_cast_requires_sail_temporal(se.data_type(), te.data_type())
        }
        (DataType::Union(sf, sm), DataType::Union(tf, tm)) if sm == tm && sf.len() == tf.len() => {
            sf.iter().zip(tf.iter()).any(|((_, s), (_, t))| {
                container_cast_requires_sail_temporal(s.data_type(), t.data_type())
            })
        }
        (_, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
            if is_structural_container(src) =>
        {
            contains_temporal_or_interval_type(src)
        }
        _ if !is_structural_container(src) && !is_structural_container(tgt) => {
            leaf_cast_requires_sail_temporal(src, tgt)
        }
        _ => false,
    }
}

/// Returns `true` when `frame` is a `RANGE` window frame with at least one finite non-null
/// `PRECEDING` or `FOLLOWING` offset bound.
pub fn has_finite_range_offset(frame: &WindowFrame) -> bool {
    frame.units == WindowFrameUnits::Range
        && matches!(
            (&frame.start_bound, &frame.end_bound),
            (
                WindowFrameBound::Preceding(v) | WindowFrameBound::Following(v),
                _
            ) | (
                _,
                WindowFrameBound::Preceding(v) | WindowFrameBound::Following(v)
            ) if !v.is_null()
        )
}

pub fn is_timestamp_range_order_logical_expr(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::ScalarFunction(func) if func.func.inner().is::<TimestampRangeOrder>()
    )
}

pub fn extract_timestamp_range_order_timezone(expr: &Expr) -> Option<Option<Arc<str>>> {
    let Expr::ScalarFunction(func) = expr else {
        return None;
    };
    let marker = func.func.inner().downcast_ref::<TimestampRangeOrder>()?;
    Some(marker.timezone_arc().cloned())
}

pub fn wrap_timestamp_range_order(expr: Expr, timezone: Option<Arc<str>>) -> Expr {
    if is_timestamp_range_order_logical_expr(&expr) {
        return expr;
    }
    ScalarUDF::from(TimestampRangeOrder::new(timezone)).call(vec![expr])
}

fn range_order_timezone_for_type(
    order_type: &DataType,
    session_tz: &Arc<str>,
) -> Option<Option<Arc<str>>> {
    match unwrap_dictionary_and_ree(order_type) {
        DataType::Timestamp(_, Some(_)) => Some(Some(Arc::clone(session_tz))),
        DataType::Timestamp(_, None) | DataType::Date32 | DataType::Date64 => Some(None),
        _ => None,
    }
}

fn common_case_type(then_types: &[DataType], else_type: Option<&DataType>) -> Option<DataType> {
    let (first_type, other_types) = match else_type {
        Some(else_type) => (else_type, then_types),
        None => then_types.split_first()?,
    };
    let common_type = other_types
        .iter()
        .try_fold(first_type.clone(), |common, dt| {
            type_union_coercion(&common, dt)
        })?;
    let sources = then_types.iter().chain(else_type).collect::<Vec<_>>();
    coerce_nested_type(common_type, &sources).ok()
}

fn widen_newly_nullable_field(target: &FieldRef, before: &FieldRef, after: &FieldRef) -> FieldRef {
    let newly_nullable = !before.is_nullable() && after.is_nullable();
    let new_nullable = target.is_nullable() || newly_nullable;
    let new_dt =
        widen_newly_nullable_nested_type(target.data_type(), before.data_type(), after.data_type());
    if new_nullable == target.is_nullable() && &new_dt == target.data_type() {
        Arc::clone(target)
    } else {
        Arc::new(
            target
                .as_ref()
                .clone()
                .with_data_type(new_dt)
                .with_nullable(new_nullable),
        )
    }
}

/// Widens nested field nullability on `target` only at positions where `before_src` was
/// non-nullable and `after_src` became nullable due to lowering a child cast inside
/// [`SessionTimestampRewriter`], preserving explicit narrowing casts and all field metadata.
fn widen_newly_nullable_nested_type(
    target: &DataType,
    before_src: &DataType,
    after_src: &DataType,
) -> DataType {
    match (target, before_src, after_src) {
        (DataType::Struct(tf), DataType::Struct(bf), DataType::Struct(af))
            if tf.len() == bf.len() && bf.len() == af.len() =>
        {
            DataType::Struct(
                tf.iter()
                    .zip(bf.iter().zip(af.iter()))
                    .map(|(t, (b, a))| widen_newly_nullable_field(t, b, a))
                    .collect(),
            )
        }
        (
            DataType::List(tf)
            | DataType::LargeList(tf)
            | DataType::FixedSizeList(tf, _)
            | DataType::ListView(tf)
            | DataType::LargeListView(tf),
            DataType::List(bf)
            | DataType::LargeList(bf)
            | DataType::FixedSizeList(bf, _)
            | DataType::ListView(bf)
            | DataType::LargeListView(bf),
            DataType::List(af)
            | DataType::LargeList(af)
            | DataType::FixedSizeList(af, _)
            | DataType::ListView(af)
            | DataType::LargeListView(af),
        ) => {
            let widened = widen_newly_nullable_field(tf, bf, af);
            match target {
                DataType::List(_) => DataType::List(widened),
                DataType::LargeList(_) => DataType::LargeList(widened),
                DataType::FixedSizeList(_, size) => DataType::FixedSizeList(widened, *size),
                DataType::ListView(_) => DataType::ListView(widened),
                DataType::LargeListView(_) => DataType::LargeListView(widened),
                _ => target.clone(),
            }
        }
        (DataType::Map(te, sorted), DataType::Map(be, _), DataType::Map(ae, _)) => {
            if let (DataType::Struct(tkv), DataType::Struct(bkv), DataType::Struct(akv)) =
                (te.data_type(), be.data_type(), ae.data_type())
                && tkv.len() == 2
                && bkv.len() == 2
                && akv.len() == 2
                && let (Some(tk), Some(tv), Some(bk), Some(bv), Some(ak), Some(av)) = (
                    tkv.first(),
                    tkv.get(1),
                    bkv.first(),
                    bkv.get(1),
                    akv.first(),
                    akv.get(1),
                )
            {
                let new_key_dt = widen_newly_nullable_nested_type(
                    tk.data_type(),
                    bk.data_type(),
                    ak.data_type(),
                );
                let new_key = if &new_key_dt == tk.data_type() {
                    Arc::clone(tk)
                } else {
                    Arc::new(tk.as_ref().clone().with_data_type(new_key_dt))
                };
                let new_val = widen_newly_nullable_field(tv, bv, av);
                if Arc::ptr_eq(&new_key, tk) && Arc::ptr_eq(&new_val, tv) {
                    target.clone()
                } else {
                    DataType::Map(
                        Arc::new(
                            te.as_ref()
                                .clone()
                                .with_data_type(DataType::Struct(vec![new_key, new_val].into())),
                        ),
                        *sorted,
                    )
                }
            } else {
                target.clone()
            }
        }
        (
            DataType::RunEndEncoded(tr, tv),
            DataType::RunEndEncoded(_, bv),
            DataType::RunEndEncoded(_, av),
        ) => DataType::RunEndEncoded(Arc::clone(tr), widen_newly_nullable_field(tv, bv, av)),
        (DataType::Union(tf, mode), DataType::Union(bf, _), DataType::Union(af, _)) => {
            let new_fields = tf
                .iter()
                .map(|(id, t)| {
                    let b = bf.iter().find(|(bid, _)| *bid == id).map(|(_, f)| f);
                    let a = af.iter().find(|(aid, _)| *aid == id).map(|(_, f)| f);
                    let merged = match (b, a) {
                        (Some(b), Some(a)) => widen_newly_nullable_field(t, b, a),
                        _ => Arc::clone(t),
                    };
                    (id, merged)
                })
                .collect();
            DataType::Union(new_fields, *mode)
        }
        _ => target.clone(),
    }
}

/// Session-aware expression rewriter shared by `sail-logical-optimizer` and out-of-band
/// logical/physical predicate and constant evaluators.
pub struct SessionTimestampRewriter<'a> {
    session_timezone: &'a str,
    session_tz_arc: Arc<str>,
    spark_tz: SparkTimeZone,
    ansi_mode: bool,
    config: &'a ConfigOptions,
    simplifier: OnceCell<ExprSimplifier>,
}

impl<'a> SessionTimestampRewriter<'a> {
    pub fn try_new(config: &'a ConfigOptions) -> Result<Self> {
        let (session_timezone, spark_tz, ansi_mode) = SparkSessionTimeZone::resolve(config)?;
        Ok(Self {
            session_timezone,
            session_tz_arc: Arc::from(session_timezone),
            spark_tz,
            ansi_mode,
            config,
            simplifier: OnceCell::new(),
        })
    }

    pub fn session_tz_arc(&self) -> &Arc<str> {
        &self.session_tz_arc
    }

    #[recursive::recursive]
    pub fn rewrite_expr(&self, expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
        let before_case_types = if let Expr::Case(case) = &expr {
            let then_types = case
                .when_then_expr
                .iter()
                .map(|(_, t)| t.get_type(schema))
                .collect::<Result<Vec<_>>>()
                .ok();
            let else_type = case
                .else_expr
                .as_ref()
                .map(|e| e.get_type(schema))
                .transpose()
                .ok();
            then_types.zip(else_type)
        } else {
            None
        };

        let down = self.rewrite_down(expr, schema)?;
        let before_cast_src_dt = match &down.data {
            Expr::Cast(c) if c.field.data_type().is_nested() => c.expr.get_type(schema).ok(),
            _ => None,
        };

        let children = down
            .data
            .map_children(|child| self.rewrite_expr(child, schema))?;
        if !children.transformed {
            return Ok(Transformed::new_transformed(
                children.data,
                down.transformed,
            ));
        }

        let up = self.rewrite_up(
            children.data,
            before_cast_src_dt.as_ref(),
            before_case_types.as_ref(),
            schema,
        )?;
        Ok(Transformed::yes(up.data))
    }

    fn rewrite_down(&self, expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
        match expr {
            Expr::WindowFunction(mut wf) => {
                if has_finite_range_offset(&wf.params.window_frame)
                    && wf.params.order_by.len() == 1
                    && let Some(sort) = wf.params.order_by.first_mut()
                    && !is_timestamp_range_order_logical_expr(&sort.expr)
                    && let Ok(order_dt) = sort.expr.get_type(schema)
                    && let Some(tz_opt) =
                        range_order_timezone_for_type(&order_dt, &self.session_tz_arc)
                {
                    let inner = std::mem::replace(&mut sort.expr, lit(false));
                    sort.expr = wrap_timestamp_range_order(inner, tz_opt);
                    return Ok(Transformed::yes(Expr::WindowFunction(wf)));
                }
                Ok(Transformed::no(Expr::WindowFunction(wf)))
            }
            Expr::BinaryExpr(BinaryExpr { left, op, right }) if is_comparison(op) => {
                if let Some(expr) = self.unwrap_date_cast(&left, op, &right, schema) {
                    Ok(Transformed::yes(expr))
                } else if let Some(expr) = op
                    .swap()
                    .and_then(|swapped| self.unwrap_date_cast(&right, swapped, &left, schema))
                {
                    Ok(Transformed::yes(expr))
                } else if let Some(expr) = self.unwrap_date_to_ltz_cast(&left, op, &right, schema) {
                    Ok(Transformed::yes(expr))
                } else if let Some(expr) = op.swap().and_then(|swapped| {
                    self.unwrap_date_to_ltz_cast(&right, swapped, &left, schema)
                }) {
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
            Expr::InList(InList {
                expr,
                list,
                negated,
            }) => {
                if let Some(unwrapped) = self.unwrap_in_list_pair(&expr, &list, negated, schema) {
                    return Ok(Transformed::yes(unwrapped));
                }
                if let Some(unwrapped) =
                    self.unwrap_in_list_date_cast(&expr, &list, negated, schema)
                {
                    return Ok(Transformed::yes(unwrapped));
                }
                if let Some(unwrapped) =
                    self.unwrap_in_list_date_to_ltz_cast(&expr, &list, negated, schema)
                {
                    return Ok(Transformed::yes(unwrapped));
                }
                Ok(Transformed::no(Expr::InList(InList {
                    expr,
                    list,
                    negated,
                })))
            }
            Expr::Cast(Cast { expr: value, field }) => {
                self.lower_cast(*value, field, false, schema)
            }
            Expr::TryCast(TryCast { expr: value, field }) => {
                self.lower_cast(*value, field, true, schema)
            }
            other => Ok(Transformed::no(other)),
        }
    }

    fn rewrite_up(
        &self,
        expr: Expr,
        before_cast_src_dt: Option<&DataType>,
        before_case_types: Option<&(Vec<DataType>, Option<DataType>)>,
        schema: &DFSchema,
    ) -> Result<Transformed<Expr>> {
        match expr {
            // Re-widen nested nullability on pinning Arrow `Cast`s (such as `cast_nested_value`
            // inside `CASE`) only at nested positions where lowering a child cast inside the
            // container expression transitioned that child from non-nullable to nullable.
            Expr::Cast(Cast { expr: inner, field }) if field.data_type().is_nested() => {
                if let Some(before_src_dt) = before_cast_src_dt
                    && let Ok(after_src_dt) = inner.get_type(schema)
                {
                    let widened = widen_newly_nullable_nested_type(
                        field.data_type(),
                        before_src_dt,
                        &after_src_dt,
                    );
                    if &widened != field.data_type() {
                        let new_field = Arc::new(field.as_ref().clone().with_data_type(widened));
                        return Ok(Transformed::yes(Expr::Cast(Cast::new_from_field(
                            inner, new_field,
                        ))));
                    }
                }
                Ok(Transformed::no(Expr::Cast(Cast { expr: inner, field })))
            }
            Expr::Case(mut case) => {
                let then_types = case
                    .when_then_expr
                    .iter()
                    .map(|(_, t)| t.get_type(schema))
                    .collect::<Result<Vec<_>>>()?;
                let else_type = case
                    .else_expr
                    .as_ref()
                    .map(|e| e.get_type(schema))
                    .transpose()?;
                if let Some((before_then, before_else)) = before_case_types
                    && &then_types == before_then
                    && &else_type == before_else
                {
                    return Ok(Transformed::no(Expr::Case(case)));
                }
                let Some(common_type) = common_case_type(&then_types, else_type.as_ref()) else {
                    return Ok(Transformed::no(Expr::Case(case)));
                };
                if !common_type.is_nested() {
                    return Ok(Transformed::no(Expr::Case(case)));
                }
                let mut updated = false;
                for ((_, then_expr), then_dt) in case.when_then_expr.iter_mut().zip(&then_types) {
                    if then_dt != &common_type {
                        let inner = match std::mem::replace(then_expr.as_mut(), lit(false)) {
                            Expr::Cast(c) if c.field.data_type().is_nested() => *c.expr,
                            other => other,
                        };
                        **then_expr = Expr::Cast(Cast::new(Box::new(inner), common_type.clone()));
                        updated = true;
                    }
                }
                if let (Some(else_expr), Some(else_dt)) = (&mut case.else_expr, &else_type)
                    && else_dt != &common_type
                {
                    let inner = match std::mem::replace(else_expr.as_mut(), lit(false)) {
                        Expr::Cast(c) if c.field.data_type().is_nested() => *c.expr,
                        other => other,
                    };
                    **else_expr = Expr::Cast(Cast::new(Box::new(inner), common_type));
                    updated = true;
                }
                if updated {
                    Ok(Transformed::yes(Expr::Case(case)))
                } else {
                    Ok(Transformed::no(Expr::Case(case)))
                }
            }
            other => Ok(Transformed::no(other)),
        }
    }

    fn lower_cast(
        &self,
        value: Expr,
        field: FieldRef,
        is_try: bool,
        schema: &DFSchema,
    ) -> Result<Transformed<Expr>> {
        let restore = |value: Expr, field: FieldRef| {
            if is_try {
                Expr::TryCast(TryCast::new_from_field(Box::new(value), field))
            } else {
                Expr::Cast(Cast::new_from_field(Box::new(value), field))
            }
        };

        let raw_source_type = value.get_type(schema)?;
        let raw_target_type = field.data_type();
        let source_leaf = unwrap_dictionary_and_ree(&raw_source_type);

        // 1. Any temporal/interval (or nested container containing temporal/interval) -> String
        if matches!(
            raw_target_type,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) && contains_temporal_or_interval_type(source_leaf)
        {
            let tz = Some(Arc::clone(&self.session_tz_arc));
            let udf = match raw_target_type {
                DataType::LargeUtf8 => ScalarUDF::from(ToLargeUtf8::new().with_timezone(tz)),
                DataType::Utf8View => ScalarUDF::from(ToUtf8View::new().with_timezone(tz)),
                _ => ScalarUDF::from(ToUtf8::new().with_timezone(tz)),
            };
            return Ok(Transformed::yes(udf.call(vec![value])));
        }

        // 2. Container / encoded target casts
        if is_structural_container(&raw_source_type) || is_any_container_or_encoded(raw_target_type)
        {
            if container_cast_requires_sail_temporal(&raw_source_type, raw_target_type) {
                let target_field = normalize_field_timestamps_to_utc(&field);
                let udf = ContainerTemporalCast::new(
                    target_field,
                    Some(Arc::clone(&self.session_tz_arc)),
                    self.ansi_mode,
                    is_try,
                    is_try,
                );
                return Ok(Transformed::yes(ScalarUDF::from(udf).call(vec![value])));
            }
            let normalized_field = normalize_field_timestamps_to_utc(&field);
            if normalized_field != field {
                return Ok(Transformed::yes(restore(value, normalized_field)));
            }
            return Ok(Transformed::no(restore(value, field)));
        }

        // Never lower `Numeric <-> Timestamp`, `Numeric <-> Time`, or `Time -> Timestamp` here:
        // internal physical tick casts use `Expr::Cast(Timestamp, Int64)` / `Expr::Cast(Int64, Timestamp)`,
        // and explicit SQL casts go through `sail-plan`'s `cast.rs`.
        let is_numeric_or_decimal = |dt: &DataType| {
            dt.is_numeric()
                || matches!(
                    dt,
                    DataType::Decimal32(..)
                        | DataType::Decimal64(..)
                        | DataType::Decimal128(..)
                        | DataType::Decimal256(..)
                )
        };
        if (is_numeric_or_decimal(source_leaf)
            && matches!(
                raw_target_type,
                DataType::Timestamp(_, _) | DataType::Time32(_) | DataType::Time64(_)
            ))
            || (matches!(
                source_leaf,
                DataType::Timestamp(_, _) | DataType::Time32(_) | DataType::Time64(_)
            ) && is_numeric_or_decimal(raw_target_type))
            || (matches!(source_leaf, DataType::Time32(_) | DataType::Time64(_))
                && matches!(raw_target_type, DataType::Timestamp(_, _)))
        {
            let normalized_field = normalize_field_timestamps_to_utc(&field);
            if normalized_field != field {
                return Ok(Transformed::yes(restore(value, normalized_field)));
            }
            return Ok(Transformed::no(restore(value, field)));
        }

        // 3. Timestamp <-> Timestamp
        if let (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2)) =
            (source_leaf, raw_target_type)
        {
            match (tz1.is_some(), tz2.is_some()) {
                (true, true) => {
                    if u1 == u2 {
                        let canonical_target = DataType::Timestamp(*u2, Some(Arc::from("UTC")));
                        if raw_source_type == canonical_target {
                            return Ok(Transformed::yes(value));
                        }
                        let normalized_field = normalize_field_timestamps_to_utc(&field);
                        if normalized_field != field {
                            return Ok(Transformed::yes(restore(value, normalized_field)));
                        }
                        return Ok(Transformed::no(restore(value, field)));
                    } else if unit_rank(*u1) > unit_rank(*u2) {
                        return Ok(Transformed::yes(
                            ScalarUDF::from(TimestampUnitDownscale::new(*u2, true))
                                .call(vec![value]),
                        ));
                    } else {
                        let normalized_field = normalize_field_timestamps_to_utc(&field);
                        if normalized_field != field {
                            return Ok(Transformed::yes(restore(value, normalized_field)));
                        }
                        return Ok(Transformed::no(restore(value, field)));
                    }
                }
                (false, false) => {
                    if u1 == u2 && &raw_source_type == raw_target_type {
                        return Ok(Transformed::yes(value));
                    } else if unit_rank(*u1) > unit_rank(*u2) {
                        return Ok(Transformed::yes(
                            ScalarUDF::from(TimestampUnitDownscale::new(*u2, false))
                                .call(vec![value]),
                        ));
                    } else {
                        return Ok(Transformed::no(restore(value, field)));
                    }
                }
                (false, true) => {
                    return Ok(Transformed::yes(cast_timestamp_tz_and_unit(
                        value,
                        *u1,
                        *u2,
                        true,
                        &self.session_tz_arc,
                        is_try,
                    )));
                }
                (true, false) => {
                    return Ok(Transformed::yes(cast_timestamp_tz_and_unit(
                        value,
                        *u1,
                        *u2,
                        false,
                        self.session_timezone,
                        is_try,
                    )));
                }
            }
        }

        // 4. Date32 / Date64 -> Timestamp
        if let (DataType::Date32 | DataType::Date64, DataType::Timestamp(u, tz_opt)) =
            (source_leaf, raw_target_type)
        {
            // Keep `Date32 -> Timestamp(Microsecond, None)` as Arrow `Expr::Cast` (proleptic
            // `days * 86_400_000_000`).
            if matches!(source_leaf, DataType::Date32)
                && *u == TimeUnit::Microsecond
                && tz_opt.is_none()
            {
                return Ok(Transformed::no(restore(value, field)));
            }
            let udf = Timestamp::try_new(
                Some(Arc::clone(&self.session_tz_arc)),
                self.ansi_mode,
                is_try,
            )?
            .with_is_ltz(tz_opt.is_some())
            .with_target_unit(*u)
            .with_null_on_overflow(is_try);
            return Ok(Transformed::yes(ScalarUDF::from(udf).call(vec![value])));
        }

        // 5. Timestamp | Date64 | String -> Date32 / Date64
        if matches!(raw_target_type, DataType::Date32 | DataType::Date64) {
            let needs_date_udf = match (source_leaf, raw_target_type) {
                (DataType::Timestamp(_, _), _) => true,
                (DataType::Date64, DataType::Date32) => true,
                (s, _) if s.is_string() => true,
                _ => false,
            };
            if needs_date_udf {
                let date_expr = ScalarUDF::from(Date::from_parts(
                    is_try,
                    Some(Arc::clone(&self.session_tz_arc)),
                    self.ansi_mode,
                    false,
                    is_try,
                ))
                .call(vec![value]);
                let out = if *raw_target_type == DataType::Date64 {
                    cast(date_expr, DataType::Date64)
                } else {
                    date_expr
                };
                return Ok(Transformed::yes(out));
            }
        }

        // 6. String | Time | Timestamp -> Time32 / Time64
        if matches!(raw_target_type, DataType::Time32(_) | DataType::Time64(_))
            && (source_leaf.is_string()
                || matches!(
                    source_leaf,
                    DataType::Time32(_) | DataType::Time64(_) | DataType::Timestamp(_, _)
                ))
        {
            if &raw_source_type == raw_target_type {
                return Ok(Transformed::yes(value));
            }
            let precision = time_precision_for_data_type(raw_target_type).unwrap_or(6);
            let udf = Time::new_cast(
                self.ansi_mode,
                Some(Arc::clone(&self.session_tz_arc)),
                precision,
                is_try,
            );
            return Ok(Transformed::yes(ScalarUDF::from(udf).call(vec![value])));
        }

        // 7. String -> Timestamp
        if source_leaf.is_string()
            && let DataType::Timestamp(u, tz_opt) = raw_target_type
        {
            let udf = Timestamp::try_new(
                Some(Arc::clone(&self.session_tz_arc)),
                self.ansi_mode,
                is_try,
            )?
            .with_is_ltz(tz_opt.is_some())
            .with_target_unit(*u)
            .with_null_on_overflow(is_try);
            return Ok(Transformed::yes(ScalarUDF::from(udf).call(vec![value])));
        }

        // 8. String -> Interval / Duration
        if source_leaf.is_string() {
            let qualifier = field_spark_interval_metadata(&field)?;
            match raw_target_type {
                DataType::Interval(IntervalUnit::YearMonth) => {
                    return Ok(Transformed::yes(
                        ScalarUDF::from(YearMonthInterval::new(qualifier, is_try))
                            .call(vec![value]),
                    ));
                }
                DataType::Duration(TimeUnit::Microsecond) => {
                    return Ok(Transformed::yes(
                        ScalarUDF::from(DayTimeInterval::new(qualifier, is_try)).call(vec![value]),
                    ));
                }
                DataType::Interval(IntervalUnit::MonthDayNano) => {
                    return Ok(Transformed::yes(
                        ScalarUDF::from(CalendarInterval::new(
                            qualifier,
                            is_try || !self.ansi_mode,
                        ))
                        .call(vec![value]),
                    ));
                }
                _ => {}
            }
        }

        Ok(Transformed::no(restore(value, field)))
    }

    fn unwrap_pair(
        &self,
        cast_expr: &Expr,
        constant: &Expr,
        schema: &DFSchema,
    ) -> Option<(Expr, Expr)> {
        let Expr::Cast(Cast { expr: value, field }) = cast_expr else {
            return None;
        };
        let DataType::Timestamp(unit, Some(_)) = field.data_type() else {
            return None;
        };
        if is_foldable_constant(value) {
            return None;
        }
        let DataType::Timestamp(value_unit, None) =
            *unwrap_dictionary_and_ree(&value.get_type(schema).ok()?)
        else {
            return None;
        };
        let u_ticks = self.timestamp_ltz_constant_ticks(constant, *unit)?;
        let w_ticks = bijective_monotone_local_ticks(&self.spark_tz, u_ticks, *unit)?;
        let rescaled = if value_unit == *unit
            && matches!(value.get_type(schema).ok()?, DataType::Timestamp(_, None))
        {
            value.as_ref().clone()
        } else if unit_rank(value_unit) > unit_rank(*unit) {
            ScalarUDF::from(TimestampUnitDownscale::new(*unit, false))
                .call(vec![value.as_ref().clone()])
        } else {
            cast(value.as_ref().clone(), DataType::Timestamp(*unit, None))
        };
        Some((rescaled, lit(timestamp_scalar(w_ticks, *unit, None))))
    }

    fn unwrap_in_list_pair(
        &self,
        cast_expr: &Expr,
        list: &[Expr],
        negated: bool,
        schema: &DFSchema,
    ) -> Option<Expr> {
        if list.is_empty() {
            return None;
        }
        let pairs = list
            .iter()
            .map(|item| self.unwrap_pair(cast_expr, item, schema))
            .collect::<Option<Vec<_>>>()?;
        let first_val = pairs.first()?.0.clone();
        let walls = pairs.into_iter().map(|(_, wall)| wall).collect();
        Some(Expr::InList(InList::new(
            Box::new(first_val),
            walls,
            negated,
        )))
    }

    fn date_cast_bounds(
        &self,
        cast_expr: &Expr,
        constant: &Expr,
        schema: &DFSchema,
    ) -> Option<(Expr, Expr, Expr)> {
        let Expr::Cast(Cast { expr: value, field }) = cast_expr else {
            return None;
        };
        let target_dt = field.data_type();
        if !matches!(target_dt, DataType::Date32 | DataType::Date64) || is_foldable_constant(value)
        {
            return None;
        }
        if value.is_volatile() {
            return None;
        }
        let raw_val_dt = value.get_type(schema).ok()?;
        let DataType::Timestamp(unit, Some(ref col_tz)) = *unwrap_dictionary_and_ree(&raw_val_dt)
        else {
            return None;
        };
        // `Timestamp(Second | Millisecond)` spans years beyond `Date32`'s `i32` day range
        // (`±5.88M` years) where `CAST(ts AS DATE)` overflows; `Microsecond | Nanosecond` never
        // overflows `Date32` or `Date64` for any `i64` tick value.
        if !matches!(unit, TimeUnit::Microsecond | TimeUnit::Nanosecond) {
            return None;
        }
        let days = self.date_constant_days(constant, target_dt)?;
        let (lower, upper) = date_utc_bounds_ticks(&self.spark_tz, days, unit)?;
        let val_expr = if matches!(raw_val_dt, DataType::Timestamp(_, Some(_))) {
            value.as_ref().clone()
        } else {
            cast(
                value.as_ref().clone(),
                DataType::Timestamp(unit, Some(Arc::clone(col_tz))),
            )
        };
        let start = lit(timestamp_scalar(lower, unit, Some(Arc::clone(col_tz))));
        let end = lit(timestamp_scalar(upper, unit, Some(Arc::clone(col_tz))));
        Some((val_expr, start, end))
    }

    fn unwrap_date_cast(
        &self,
        cast_expr: &Expr,
        op: Operator,
        constant: &Expr,
        schema: &DFSchema,
    ) -> Option<Expr> {
        let (value, start, end) = self.date_cast_bounds(cast_expr, constant, schema)?;
        Some(match op {
            Operator::Eq => value.clone().gt_eq(start).and(value.lt(end)),
            Operator::NotEq => value.clone().lt(start).or(value.gt_eq(end)),
            Operator::Lt => value.lt(start),
            Operator::LtEq => value.lt(end),
            Operator::Gt => value.gt_eq(end),
            Operator::GtEq => value.gt_eq(start),
            Operator::IsNotDistinctFrom => is_true(value.clone().gt_eq(start).and(value.lt(end))),
            Operator::IsDistinctFrom => is_not_true(value.clone().gt_eq(start).and(value.lt(end))),
            _ => return None,
        })
    }

    fn unwrap_in_list_date_cast(
        &self,
        cast_expr: &Expr,
        list: &[Expr],
        negated: bool,
        schema: &DFSchema,
    ) -> Option<Expr> {
        if list.is_empty() {
            return None;
        }
        let bounds = list
            .iter()
            .map(|item| self.date_cast_bounds(cast_expr, item, schema))
            .collect::<Option<Vec<_>>>()?;
        let mut iter = bounds.into_iter();
        let (first_val, first_start, first_end) = iter.next()?;
        if negated {
            let first = first_val
                .clone()
                .lt(first_start)
                .or(first_val.clone().gt_eq(first_end));
            Some(iter.fold(first, |acc, (v, s, e)| {
                acc.and(v.clone().lt(s).or(v.gt_eq(e)))
            }))
        } else {
            let first = first_val
                .clone()
                .gt_eq(first_start)
                .and(first_val.clone().lt(first_end));
            Some(iter.fold(first, |acc, (v, s, e)| {
                acc.or(v.clone().gt_eq(s).and(v.lt(e)))
            }))
        }
    }

    fn date_to_ltz_floor_info(
        &self,
        cast_expr: &Expr,
        constant: &Expr,
        schema: &DFSchema,
    ) -> Option<(Expr, i32, bool)> {
        let Expr::Cast(Cast { expr: value, field }) = cast_expr else {
            return None;
        };
        let DataType::Timestamp(unit, Some(_)) = field.data_type() else {
            return None;
        };
        if is_foldable_constant(value) || value.is_volatile() {
            return None;
        }
        let raw_val_dt = value.get_type(schema).ok()?;
        if *unwrap_dictionary_and_ree(&raw_val_dt) != DataType::Date32 {
            return None;
        }
        let u_const = self.timestamp_ltz_constant_ticks(constant, *unit)?;
        let d = self.spark_tz.utc_ticks_to_days(u_const, *unit)?;
        let d_prev = d.checked_sub(1)?;
        let d_next = d.checked_add(1)?;
        let s_prev = self.spark_tz.days_to_utc_ticks(d_prev, *unit)?;
        let s_d = self.spark_tz.days_to_utc_ticks(d, *unit)?;
        let s_next = self.spark_tz.days_to_utc_ticks(d_next, *unit)?;
        if !(s_prev < s_d && s_d <= u_const && u_const < s_next) {
            return None;
        }
        if !is_offset_stable_36h(&self.spark_tz, s_d, *unit)
            || !is_offset_stable_36h(&self.spark_tz, s_next, *unit)
        {
            return None;
        }
        let date_expr = if raw_val_dt == DataType::Date32 {
            value.as_ref().clone()
        } else {
            cast(value.as_ref().clone(), DataType::Date32)
        };
        Some((date_expr, d, u_const == s_d))
    }

    fn unwrap_date_to_ltz_cast(
        &self,
        cast_expr: &Expr,
        op: Operator,
        constant: &Expr,
        schema: &DFSchema,
    ) -> Option<Expr> {
        let (date_expr, days, exact_midnight) =
            self.date_to_ltz_floor_info(cast_expr, constant, schema)?;
        let floor_date = lit(ScalarValue::Date32(Some(days)));
        Some(match op {
            Operator::Gt => date_expr.gt(floor_date),
            Operator::LtEq => date_expr.lt_eq(floor_date),
            Operator::GtEq => {
                if exact_midnight {
                    date_expr.gt_eq(floor_date)
                } else {
                    date_expr.gt(floor_date)
                }
            }
            Operator::Lt => {
                if exact_midnight {
                    date_expr.lt(floor_date)
                } else {
                    date_expr.lt_eq(floor_date)
                }
            }
            Operator::Eq => {
                if exact_midnight {
                    date_expr.eq(floor_date)
                } else {
                    false_if_not_null(date_expr)
                }
            }
            Operator::NotEq => {
                if exact_midnight {
                    date_expr.not_eq(floor_date)
                } else {
                    true_if_not_null(date_expr)
                }
            }
            Operator::IsNotDistinctFrom => {
                if exact_midnight {
                    Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(date_expr),
                        Operator::IsNotDistinctFrom,
                        Box::new(floor_date),
                    ))
                } else {
                    lit(false)
                }
            }
            Operator::IsDistinctFrom => {
                if exact_midnight {
                    Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(date_expr),
                        Operator::IsDistinctFrom,
                        Box::new(floor_date),
                    ))
                } else {
                    lit(true)
                }
            }
            _ => return None,
        })
    }

    fn unwrap_in_list_date_to_ltz_cast(
        &self,
        cast_expr: &Expr,
        list: &[Expr],
        negated: bool,
        schema: &DFSchema,
    ) -> Option<Expr> {
        if list.is_empty() {
            return None;
        }
        let infos = list
            .iter()
            .map(|item| self.date_to_ltz_floor_info(cast_expr, item, schema))
            .collect::<Option<Vec<_>>>()?;
        let date_expr = infos.first()?.0.clone();
        let matching_dates: Vec<Expr> = infos
            .into_iter()
            .filter_map(|(_, d, exact)| exact.then(|| lit(ScalarValue::Date32(Some(d)))))
            .collect();
        if matching_dates.is_empty() {
            Some(if negated {
                true_if_not_null(date_expr)
            } else {
                false_if_not_null(date_expr)
            })
        } else {
            Some(Expr::InList(InList::new(
                Box::new(date_expr),
                matching_dates,
                negated,
            )))
        }
    }

    fn constant_value(&self, constant: &Expr) -> Option<ScalarValue> {
        if !is_foldable_constant(constant) {
            return None;
        }
        if let Expr::Literal(value, _) = constant {
            return Some(value.clone());
        }
        let rewritten = self
            .rewrite_expr(constant.clone(), &DFSchema::empty())
            .ok()?
            .data;
        let simplified = self
            .simplifier
            .get_or_init(|| {
                ExprSimplifier::new(
                    SimplifyContext::builder()
                        .with_schema(Arc::new(DFSchema::empty()))
                        .with_config_options(Arc::new(self.config.clone()))
                        .build(),
                )
                .with_max_cycles(10)
            })
            .simplify(rewritten)
            .ok()?;
        match simplified {
            Expr::Literal(value, _) => Some(value),
            _ => None,
        }
    }

    fn timestamp_ltz_constant_ticks(&self, constant: &Expr, unit: TimeUnit) -> Option<i64> {
        let value = self.constant_value(constant)?;
        match (value, unit) {
            (ScalarValue::TimestampSecond(Some(v), Some(_)), TimeUnit::Second) => Some(v),
            (ScalarValue::TimestampMillisecond(Some(v), Some(_)), TimeUnit::Millisecond) => Some(v),
            (ScalarValue::TimestampMicrosecond(Some(v), Some(_)), TimeUnit::Microsecond) => Some(v),
            (ScalarValue::TimestampNanosecond(Some(v), Some(_)), TimeUnit::Nanosecond) => Some(v),
            _ => None,
        }
    }

    fn date_constant_days(&self, constant: &Expr, target_dt: &DataType) -> Option<i32> {
        let value = self.constant_value(constant)?;
        match (value, target_dt) {
            (ScalarValue::Date32(Some(days)), DataType::Date32) => Some(days),
            (ScalarValue::Date64(Some(ms)), DataType::Date64) if ms.rem_euclid(86_400_000) == 0 => {
                i32::try_from(ms.div_euclid(86_400_000)).ok()
            }
            _ => None,
        }
    }
}

fn false_if_not_null(expr: Expr) -> Expr {
    expr.is_null().and(lit(ScalarValue::Boolean(None)))
}

fn true_if_not_null(expr: Expr) -> Expr {
    expr.is_not_null().or(lit(ScalarValue::Boolean(None)))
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

fn is_foldable_constant(expr: &Expr) -> bool {
    !expr
        .exists(|expr| {
            Ok(match expr {
                Expr::Literal(..)
                | Expr::Cast(_)
                | Expr::TryCast(_)
                | Expr::BinaryExpr(_)
                | Expr::Negative(_) => false,
                Expr::ScalarFunction(ScalarFunction { func, args }) => {
                    match func.signature().volatility {
                        Volatility::Immutable => false,
                        Volatility::Stable => args.is_empty(),
                        Volatility::Volatile => true,
                    }
                }
                _ => true,
            })
        })
        .unwrap_or(true)
}

fn timestamp_scalar(value: i64, unit: TimeUnit, tz: Option<Arc<str>>) -> ScalarValue {
    match unit {
        TimeUnit::Second => ScalarValue::TimestampSecond(Some(value), tz),
        TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(Some(value), tz),
        TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(Some(value), tz),
        TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(Some(value), tz),
    }
}

/// Rewrites a single logical expression's temporal casts, binary/`IN` comparisons, and finite
/// `RANGE` window `ORDER BY` expressions using `config`'s Spark session time zone and ANSI mode.
pub fn rewrite_session_timestamp_expr_transformed(
    expr: Expr,
    schema: &DFSchema,
    config: &ConfigOptions,
) -> Result<Transformed<Expr>> {
    let rewriter = SessionTimestampRewriter::try_new(config)?;
    rewriter.rewrite_expr(expr, schema)
}

/// Rewrites a single logical expression's temporal casts, binary/`IN` comparisons, and finite
/// `RANGE` window `ORDER BY` expressions using `config`'s Spark session time zone and ANSI mode.
pub fn rewrite_session_timestamp_expr(
    expr: Expr,
    schema: &DFSchema,
    config: &ConfigOptions,
) -> Result<Expr> {
    rewrite_session_timestamp_expr_transformed(expr, schema, config).map(|t| t.data)
}

/// Coerces `expr` against `schema` and rewrites any resulting temporal casts/comparisons in
/// `session`'s active Spark session time zone, returning both the configured [`ExprSimplifier`]
/// and the rewritten [`Expr`] (for callers like Iceberg `simplify_overwrite_expr` that apply
/// custom simplification guards).
pub fn coerce_and_rewrite_with_session_timezone(
    expr: Expr,
    schema: &DFSchemaRef,
    session: &dyn Session,
) -> Result<(ExprSimplifier, Expr)> {
    let context = SimplifyContextBuilder::default()
        .with_schema(Arc::clone(schema))
        .with_config_options(Arc::new(session.config_options().clone()))
        .with_query_execution_start_time(session.execution_props().query_execution_start_time)
        .build();
    let simplifier = ExprSimplifier::new(context).with_max_cycles(10);
    let coerced = simplifier.coerce(expr, schema)?;
    let rewritten = rewrite_session_timestamp_expr(coerced, schema, session.config_options())?;
    Ok((simplifier, rewritten))
}

/// Coerces, rewrites temporal casts/comparisons in `session`'s active Spark session time zone,
/// and simplifies `expr` against `schema`.
pub fn coerce_and_simplify_with_session_timezone(
    expr: Expr,
    schema: &DFSchemaRef,
    session: &dyn Session,
) -> Result<Expr> {
    let (simplifier, rewritten) = coerce_and_rewrite_with_session_timezone(expr, schema, session)?;
    simplifier.simplify(rewritten)
}
