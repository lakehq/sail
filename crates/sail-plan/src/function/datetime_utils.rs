// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, Fields, IntervalUnit, Metadata, TimeUnit, UnionFields,
};
use datafusion_common::{DFSchema, Result as DataFusionResult, ScalarValue};
use datafusion_expr::{ExprSchemable, Operator, ScalarUDF, cast, expr, lit};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{
    data_types_have_aligned_struct_names, has_aligned_field_names, has_unique_field_names,
    list_element_field, struct_fields_by_name, struct_names_same_unique_set,
    unpacked_values_nullable, unwrap_dictionary_and_ree, unwrap_encoded_field,
};
use sail_common_datafusion::metadata::{
    cast_output_nullable, coerce_nested_type, coerced_type_field, data_type_contains_time,
    explicit_cast_target_field, field_time_precision, field_with_type_metadata,
    fields_have_same_logical_type, overlay_type_metadata, sync_top_level_type_metadata,
    unwrap_field_time_encodings,
};
use sail_common_datafusion::session::plan::PlanFormatter;
use sail_common_datafusion::time_truncate::truncate_time_expr_for_coercion_if_needed;
use sail_common_datafusion::type_coercion::binary_type_coercion::{
    binary_numeric_coercion, comparison_coercion_with_session_timezone, pure_binary_coercion,
    string_coercion, time_coercion, values_temporal_coercion,
};
use sail_function::scalar::datetime::timestamp_add_interval::TimestampAddInterval;
use sail_function::scalar::datetime::timestamp_cast::{
    cast_timestamp_ntz_to_ltz, session_wall_clock,
};
use sail_function::scalar::r#struct::struct_rename::{
    can_cast_struct_for_coercion, cast_struct_for_coercion, cast_struct_for_coercion_to_field,
};
use sail_logical_optimizer::type_coercion::coerce_expr_to_target_field;

use crate::config::PlanConfig;
use crate::error::{PlanError, PlanResult};
use crate::function::common::ScalarFunctionInput;

/// Spark's TIMESTAMP +/- INTERVAL, which adds the months and days of the interval to the
/// wall-clock time in the session time zone (`DateTimeUtils.timestampAddInterval`). Arrow adds a
/// day-time interval as a duration, and the months and days of other intervals in the time zone of
/// the label. Returns `None` when they agree, or when the operands are not a TIMESTAMP and an
/// interval.
pub(crate) fn session_timestamp_interval_arithmetic(
    left: &expr::Expr,
    left_type: &DataType,
    op: Operator,
    right: &expr::Expr,
    right_type: &DataType,
    session_timezone: &Arc<str>,
) -> Option<expr::Expr> {
    let left_leaf = unwrap_dictionary_and_ree(left_type);
    let right_leaf = unwrap_dictionary_and_ree(right_type);
    let (timestamp, ts_raw_type, ts_unit, label, interval, iv_raw_type, iv_leaf) =
        match (op, left_leaf, right_leaf) {
            (Operator::Plus | Operator::Minus, DataType::Timestamp(unit, Some(label)), _)
                if is_interval(right_leaf) =>
            {
                (left, left_type, *unit, label, right, right_type, right_leaf)
            }
            (Operator::Plus, _, DataType::Timestamp(unit, Some(label)))
                if is_interval(left_leaf) =>
            {
                (right, right_type, *unit, label, left, left_type, left_leaf)
            }
            _ => return None,
        };
    let has_encoded = left_type != left_leaf || right_type != right_leaf;
    // Without DST changes, days are 24 hours, and months agree in the same time zone.
    if has_constant_offset(session_timezone)
        && (matches!(iv_leaf, DataType::Duration(_)) || label == session_timezone)
    {
        if !has_encoded {
            return None;
        }
        let ts_leaf = DataType::Timestamp(ts_unit, Some(Arc::clone(label)));
        let ts_expr = if ts_raw_type == &ts_leaf {
            timestamp.clone()
        } else {
            cast(timestamp.clone(), ts_leaf)
        };
        let iv_expr = if iv_raw_type == iv_leaf {
            interval.clone()
        } else {
            cast(interval.clone(), iv_leaf.clone())
        };
        return Some(if op == Operator::Minus {
            ts_expr - iv_expr
        } else {
            ts_expr + iv_expr
        });
    }
    let session_label =
        sail_common_datafusion::utils::datetime::arrow_timezone_label(session_timezone);
    let interval_expr = if iv_raw_type == iv_leaf {
        interval.clone()
    } else {
        cast(interval.clone(), iv_leaf.clone())
    };
    let use_arrow_direct = has_constant_offset(session_timezone)
        && (matches!(iv_leaf, DataType::Duration(_))
            || session_label.as_ref() == session_timezone.as_ref());
    // A day-time interval shorter than a day only adds to the instant.
    let is_short_duration = matches!(
        &interval_expr,
        expr::Expr::Literal(ScalarValue::DurationMicrosecond(Some(micros)), _)
            if micros.unsigned_abs() < 86_400_000_000
    );
    let target_unit = if use_arrow_direct || is_short_duration {
        ts_unit
    } else {
        TimeUnit::Microsecond
    };
    let target_ts = DataType::Timestamp(target_unit, Some(Arc::from(session_label.as_ref())));
    // The result is labelled with the session time zone, which functions such as `hour` read it in.
    let timestamp = if ts_raw_type == &target_ts {
        timestamp.clone()
    } else {
        cast(timestamp.clone(), target_ts)
    };
    if use_arrow_direct || is_short_duration {
        return Some(if op == Operator::Minus {
            timestamp - interval_expr
        } else {
            timestamp + interval_expr
        });
    }
    Some(add_interval_in_session_timezone(
        timestamp,
        interval_expr,
        op == Operator::Minus,
        session_timezone,
    ))
}

/// Adds an interval to a TIMESTAMP like Spark: the months and then the days on the wall-clock time
/// in the session time zone, and the rest on the instant. A day-time interval adds its whole days
/// as days. The result keeps the zone label of the TIMESTAMP.
pub(crate) fn add_interval_in_session_timezone(
    timestamp: expr::Expr,
    interval: expr::Expr,
    negated: bool,
    session_timezone: &Arc<str>,
) -> expr::Expr {
    ScalarUDF::from(TimestampAddInterval::new()).call(vec![
        timestamp,
        interval,
        lit(session_timezone.as_ref()),
        lit(negated),
    ])
}

fn coerced_time_unit(lhs: TimeUnit, rhs: TimeUnit) -> TimeUnit {
    match (lhs, rhs) {
        (TimeUnit::Second, TimeUnit::Second) => TimeUnit::Second,
        (TimeUnit::Nanosecond, _) | (_, TimeUnit::Nanosecond) => TimeUnit::Nanosecond,
        (TimeUnit::Microsecond, _) | (_, TimeUnit::Microsecond) => TimeUnit::Microsecond,
        (TimeUnit::Millisecond, _) | (_, TimeUnit::Millisecond) => TimeUnit::Millisecond,
    }
}

/// Spark's TIMESTAMP - TIMESTAMP, which subtracts the wall-clock times in the session time zone
/// (`DateTimeUtils.subtractTimestamps`). Arrow subtracts the instants. Returns `None` when they
/// agree, or when the operands are not both TIMESTAMP.
pub(crate) fn session_timestamp_subtraction(
    left: &expr::Expr,
    left_type: &DataType,
    right: &expr::Expr,
    right_type: &DataType,
    session_timezone: &Arc<str>,
) -> Option<expr::Expr> {
    let left_leaf = unwrap_dictionary_and_ree(left_type);
    let right_leaf = unwrap_dictionary_and_ree(right_type);
    match (left_leaf, right_leaf) {
        (DataType::Timestamp(lu, Some(ltz)), DataType::Timestamp(ru, Some(rtz))) => {
            if !has_constant_offset(session_timezone) {
                let timestamp_ntz = DataType::Timestamp(TimeUnit::Microsecond, None);
                Some(
                    session_wall_clock(left.clone(), &timestamp_ntz, session_timezone)
                        - session_wall_clock(right.clone(), &timestamp_ntz, session_timezone),
                )
            } else if (lu != ru && ltz != rtz) || left_type != left_leaf || right_type != right_leaf
            {
                let (lhs_target, rhs_target) = if lu != ru && ltz != rtz {
                    let target =
                        DataType::Timestamp(coerced_time_unit(*lu, *ru), Some(Arc::from("UTC")));
                    (target.clone(), target)
                } else {
                    (left_leaf.clone(), right_leaf.clone())
                };
                let lhs = if left_type == &lhs_target {
                    left.clone()
                } else {
                    cast(left.clone(), lhs_target)
                };
                let rhs = if right_type == &rhs_target {
                    right.clone()
                } else {
                    cast(right.clone(), rhs_target)
                };
                Some(lhs - rhs)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Whether a time zone label is UTC or a fixed offset, in which days are 24 hours. Spark's short IDs
/// EST, MST and HST are fixed offsets (`java.time.ZoneId.SHORT_IDS`), unlike the zones of the same
/// names in the time zone database.
pub(crate) fn has_constant_offset(timezone: &str) -> bool {
    matches!(
        SparkTimeZone::parse(timezone),
        Ok(SparkTimeZone::FixedOffset(_))
    )
}

pub(super) fn is_interval(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Duration(TimeUnit::Microsecond)
            | DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::MonthDayNano)
    )
}

/// Spark's common type for TIMESTAMP_NTZ and TIMESTAMP values is TIMESTAMP, which Sail labels with
/// the session time zone. DataFusion would read TIMESTAMP_NTZ values as UTC and keep the TIMESTAMP
/// values' own zone label, which other functions read them in.
pub(crate) fn coerce_timestamp_ntz_values(
    values: Vec<expr::Expr>,
    schema: &DFSchema,
    session_timezone: &Arc<str>,
) -> PlanResult<Vec<expr::Expr>> {
    let types = values
        .iter()
        .map(|value| value.get_type(schema))
        .collect::<Result<Vec<_>, _>>()?;
    if is_timestamp_ntz_mix(&types) {
        return Ok(values
            .into_iter()
            .zip(types)
            .map(|(value, data_type)| {
                cast_to_session_timestamp(value, &data_type, session_timezone)
            })
            .collect());
    }
    // Nested values mix TIMESTAMP_NTZ and TIMESTAMP in the same position.
    let mut common = None::<(DataType, bool)>;
    for data_type in types.iter().filter(|data_type| !data_type.is_null()) {
        common = Some(match common {
            None => (data_type.clone(), false),
            Some((common, mixed)) => {
                let Some((common, other)) =
                    common_timestamp_type(&common, data_type, session_timezone)
                else {
                    return Ok(cast_session_timestamps(values, &types, session_timezone));
                };
                (common, mixed || other)
            }
        });
    }
    let Some((target, true)) = common else {
        return Ok(values);
    };
    Ok(values
        .into_iter()
        .zip(types)
        .map(|(value, data_type)| {
            cast_to_common_timestamp_type(value, &data_type, &target, session_timezone)
        })
        .collect())
}

/// Whether the types mix TIMESTAMP_NTZ with TIMESTAMP.
pub(crate) fn is_timestamp_ntz_mix(types: &[DataType]) -> bool {
    types.iter().any(|data_type| {
        matches!(
            unwrap_dictionary_and_ree(data_type),
            DataType::Timestamp(_, None)
        )
    }) && types.iter().any(|data_type| {
        matches!(
            unwrap_dictionary_and_ree(data_type),
            DataType::Timestamp(_, Some(_))
        )
    })
}

/// Casts DATE values to TIMESTAMP or TIMESTAMP_NTZ when combined with timestamp values and no
/// string values are present.
///
/// Spark casts a DATE to TIMESTAMP at the start of its day in the session time zone, whatever
/// zone labels the other values, and labels the result with the session time zone.
pub(crate) fn coerce_date_timestamp_values(
    values: Vec<expr::Expr>,
    schema: &DFSchema,
    session_timezone: &Arc<str>,
) -> PlanResult<Vec<expr::Expr>> {
    let data_types = values
        .iter()
        .map(|value| value.get_type(schema))
        .collect::<Result<Vec<_>, _>>()?;
    let is_date = |dt: &DataType| {
        matches!(
            unwrap_dictionary_and_ree(dt),
            DataType::Date32 | DataType::Date64
        )
    };
    let is_string = |dt: &DataType| unwrap_dictionary_and_ree(dt).is_string();
    if data_types.iter().any(is_string) || !data_types.iter().any(is_date) {
        return Ok(values);
    }
    let local = if data_types.iter().any(|dt| {
        matches!(
            unwrap_dictionary_and_ree(dt),
            DataType::Timestamp(_, Some(_))
        )
    }) {
        true
    } else if data_types
        .iter()
        .any(|dt| matches!(unwrap_dictionary_and_ree(dt), DataType::Timestamp(_, None)))
    {
        false
    } else {
        return Ok(values);
    };
    Ok(values
        .into_iter()
        .zip(data_types)
        .map(|(value, data_type)| {
            if local {
                cast_to_session_timestamp(value, &data_type, session_timezone)
            } else if is_date(&data_type) {
                cast(value, DataType::Timestamp(TimeUnit::Microsecond, None))
            } else {
                value
            }
        })
        .collect())
}

/// Casts a DATE, TIMESTAMP_NTZ, or TIMESTAMP value to TIMESTAMP in the session time zone, leaving
/// other values to type coercion.
pub(crate) fn cast_to_session_timestamp(
    value: expr::Expr,
    data_type: &DataType,
    session_timezone: &Arc<str>,
) -> expr::Expr {
    let target = session_timestamp_type(session_timezone);
    match unwrap_dictionary_and_ree(data_type) {
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None) => {
            cast_timestamp_ntz_to_ltz(value, session_timezone, false)
        }
        DataType::Timestamp(_, Some(_)) if data_type != &target => cast(value, target),
        _ => value,
    }
}

fn session_timestamp_type(session_timezone: &str) -> DataType {
    let label = sail_common_datafusion::utils::datetime::arrow_timezone_label(session_timezone);
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from(label.as_ref())))
}

/// A variadic function whose DATE, TIMESTAMP_NTZ, and TIMESTAMP arguments are cast to their common
/// type without string promotion.
pub(crate) fn with_timestamp_ntz_coercion<F>(
    f: F,
) -> impl Fn(ScalarFunctionInput) -> PlanResult<expr::Expr> + Send + Sync + 'static
where
    F: Fn(Vec<expr::Expr>) -> expr::Expr + Send + Sync + 'static,
{
    move |ScalarFunctionInput {
              arguments,
              function_context,
          }| {
        let timezone = &function_context.plan_config.session_timezone;
        let arguments = coerce_date_timestamp_values(arguments, function_context.schema, timezone)?;
        let arguments = coerce_timestamp_ntz_values(arguments, function_context.schema, timezone)?;
        let arguments = sail_common_datafusion::metadata::widen_mixed_time_arguments(
            arguments,
            function_context.schema,
        );
        Ok(f(arguments))
    }
}

/// Spark's common type for TIMESTAMP_NTZ and TIMESTAMP values in the same position of two types,
/// such as the elements of two arrays, which is TIMESTAMP in the session time zone. Returns `None`
/// when no position mixes them.
pub(crate) fn common_timestamp_ntz_type(
    left: &DataType,
    right: &DataType,
    session_timezone: &Arc<str>,
) -> Option<DataType> {
    match common_timestamp_type(left, right, session_timezone)? {
        (data_type, true) => Some(data_type),
        (_, false) => None,
    }
}

fn merge_ree_metadata(dt: &DataType, metadata: &mut Metadata) {
    match dt {
        DataType::RunEndEncoded(_, v) => {
            for (k, val) in v.metadata() {
                if !metadata.contains_key(k) {
                    metadata.insert(k.clone(), val.clone());
                }
            }
            merge_ree_metadata(v.data_type(), metadata);
        }
        DataType::Dictionary(_, v) => merge_ree_metadata(v, metadata),
        _ => {}
    }
}

/// Unwraps `RunEndEncoded` wrappers recursively while preserving `Dictionary` wrappers,
/// metadata, and widened nullability so unpacked common timestamp targets never retain
/// narrow `RunEndEncoded` children that cannot hold expanded logical batch lengths.
fn unwrap_ree_data_type(dt: &DataType) -> DataType {
    let map_field = |f: &FieldRef, promote_nullable: bool| {
        let inner = unwrap_ree_data_type(f.data_type());
        if &inner == f.data_type() {
            Arc::clone(f)
        } else {
            let mut metadata = f.metadata().clone();
            merge_ree_metadata(f.data_type(), &mut metadata);
            let nullable = f.is_nullable()
                || (promote_nullable
                    && !matches!(
                        inner,
                        DataType::Dictionary(..) | DataType::RunEndEncoded(..)
                    )
                    && unpacked_values_nullable(f.data_type()));
            Arc::new(
                f.as_ref()
                    .clone()
                    .with_data_type(inner)
                    .with_nullable(nullable)
                    .with_metadata(metadata),
            )
        }
    };
    match dt {
        DataType::RunEndEncoded(_, v) => unwrap_ree_data_type(v.data_type()),
        DataType::Dictionary(k, v) => {
            let inner = unwrap_ree_data_type(v);
            if &inner == v.as_ref() {
                dt.clone()
            } else {
                DataType::Dictionary(k.clone(), Box::new(inner))
            }
        }
        DataType::List(f) => DataType::List(map_field(f, true)),
        DataType::LargeList(f) => DataType::LargeList(map_field(f, true)),
        DataType::ListView(f) => DataType::ListView(map_field(f, true)),
        DataType::LargeListView(f) => DataType::LargeListView(map_field(f, true)),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(map_field(f, true), *n),
        DataType::Map(entries, sorted) => {
            if let DataType::Struct(kv) = entries.data_type()
                && let [k, v] = kv.as_ref()
            {
                let entries_dt =
                    DataType::Struct(vec![map_field(k, false), map_field(v, true)].into());
                DataType::Map(
                    Arc::new(entries.as_ref().clone().with_data_type(entries_dt)),
                    *sorted,
                )
            } else {
                DataType::Map(map_field(entries, false), *sorted)
            }
        }
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().map(|f| map_field(f, true)).collect())
        }
        DataType::Union(fields, mode) => {
            let (ids, new_fields): (Vec<i8>, Vec<FieldRef>) = fields
                .iter()
                .map(|(id, f)| (id, map_field(f, true)))
                .unzip();
            UnionFields::try_new(ids, new_fields)
                .map(|uf| DataType::Union(uf, *mode))
                .unwrap_or_else(|_| dt.clone())
        }
        _ => dt.clone(),
    }
}

/// The common type of two types whose TIMESTAMP values are in the session time zone, and whether
/// a position mixes TIMESTAMP_NTZ and TIMESTAMP.
fn common_timestamp_type(
    left: &DataType,
    right: &DataType,
    session_timezone: &Arc<str>,
) -> Option<(DataType, bool)> {
    let field = |left: &FieldRef, right: &FieldRef, promote_nullable: bool| {
        let (data_type, mixed) =
            common_timestamp_type(left.data_type(), right.data_type(), session_timezone)?;
        let nullable = left.is_nullable()
            || right.is_nullable()
            || (promote_nullable
                && !matches!(
                    data_type,
                    DataType::Dictionary(..) | DataType::RunEndEncoded(..)
                )
                && ((&data_type != left.data_type()
                    && unpacked_values_nullable(left.data_type()))
                    || (&data_type != right.data_type()
                        && unpacked_values_nullable(right.data_type()))));
        let target = Field::new(left.name(), data_type, nullable);
        let merged = coerced_type_field(&target, &[left.as_ref(), right.as_ref()]).ok()?;
        Some((
            Arc::new(overlay_type_metadata(left.as_ref(), &merged)),
            mixed,
        ))
    };
    if left == right {
        return Some((unwrap_ree_data_type(left), false));
    }
    match (
        unwrap_dictionary_and_ree(left),
        unwrap_dictionary_and_ree(right),
    ) {
        (DataType::Timestamp(_, None), DataType::Timestamp(_, Some(_)))
        | (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, None)) => {
            Some((session_timestamp_type(session_timezone), true))
        }
        (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, Some(_))) => {
            Some((session_timestamp_type(session_timezone), false))
        }
        (DataType::List(left), DataType::List(right)) => {
            field(left, right, true).map(|(field, mixed)| (DataType::List(field), mixed))
        }
        (DataType::LargeList(left), DataType::LargeList(right)) => {
            field(left, right, true).map(|(field, mixed)| (DataType::LargeList(field), mixed))
        }
        (DataType::FixedSizeList(left, size), DataType::FixedSizeList(right, right_size))
            if size == right_size =>
        {
            field(left, right, true)
                .map(|(field, mixed)| (DataType::FixedSizeList(field, *size), mixed))
        }
        (DataType::ListView(left), DataType::ListView(right)) => {
            field(left, right, true).map(|(field, mixed)| (DataType::ListView(field), mixed))
        }
        (DataType::LargeListView(left), DataType::LargeListView(right)) => {
            field(left, right, true).map(|(field, mixed)| (DataType::LargeListView(field), mixed))
        }
        (DataType::Map(left, sorted), DataType::Map(right, _)) => {
            if let (DataType::Struct(lkv), DataType::Struct(rkv)) =
                (left.data_type(), right.data_type())
                && let ([lk, lv], [rk, rv]) = (lkv.as_ref(), rkv.as_ref())
            {
                let (k, k_mixed) = field(lk, rk, false)?;
                let (v, v_mixed) = field(lv, rv, true)?;
                let entries_dt = DataType::Struct(vec![k, v].into());
                let entries = Field::new(
                    left.name(),
                    entries_dt,
                    left.is_nullable() || right.is_nullable(),
                );
                let merged = coerced_type_field(&entries, &[left.as_ref(), right.as_ref()]).ok()?;
                Some((
                    DataType::Map(
                        Arc::new(overlay_type_metadata(left.as_ref(), &merged)),
                        *sorted,
                    ),
                    k_mixed || v_mixed,
                ))
            } else {
                field(left, right, false)
                    .map(|(field, mixed)| (DataType::Map(field, *sorted), mixed))
            }
        }
        (DataType::Union(left_fields, left_mode), DataType::Union(right_fields, right_mode))
            if left_mode == right_mode && left_fields.len() == right_fields.len() =>
        {
            let mut ids = Vec::with_capacity(left_fields.len());
            let mut fields = Vec::with_capacity(left_fields.len());
            let mut any_mixed = false;
            for ((left_id, left_field), (right_id, right_field)) in
                left_fields.iter().zip(right_fields.iter())
            {
                if left_id != right_id {
                    return None;
                }
                let (merged_field, mixed) = field(left_field, right_field, true)?;
                ids.push(left_id);
                fields.push(merged_field);
                any_mixed |= mixed;
            }
            let union_fields = UnionFields::try_new(ids, fields).ok()?;
            Some((DataType::Union(union_fields, *left_mode), any_mixed))
        }
        (DataType::Struct(left), DataType::Struct(right)) if left.len() == right.len() => {
            let fields = if struct_names_same_unique_set(left, right) {
                let right_by_name: BTreeMap<&str, &FieldRef> =
                    right.iter().map(|f| (f.name().as_str(), f)).collect();
                left.iter()
                    .map(|left| {
                        field(
                            left,
                            right_by_name.get(left.name().as_str()).copied()?,
                            true,
                        )
                    })
                    .collect::<Option<Vec<_>>>()?
            } else {
                left.iter()
                    .zip(right.iter())
                    .map(|(left, right)| field(left, right, true))
                    .collect::<Option<Vec<_>>>()?
            };
            let mixed = fields.iter().any(|(_, mixed)| *mixed);
            Some((
                DataType::Struct(
                    fields
                        .into_iter()
                        .map(|(field, _)| field)
                        .collect::<Fields>(),
                ),
                mixed,
            ))
        }
        (a, b) if a == b => Some((a.clone(), false)),
        _ => None,
    }
}

/// The types to cast two values to so that they agree on the TIMESTAMP_NTZ and TIMESTAMP values in
/// the same positions: their common type, or, when other positions differ too, the types with
/// their TIMESTAMP_NTZ and TIMESTAMP values in the session time zone, which leaves the other
/// positions to type coercion. Returns `None` when no position mixes them.
pub(crate) fn session_timestamp_targets(
    left: &DataType,
    right: &DataType,
    session_timezone: &Arc<str>,
) -> Option<(DataType, DataType)> {
    match common_timestamp_ntz_type(left, right, session_timezone) {
        Some(target) => Some((target.clone(), target)),
        None if mixes_timestamp_ntz(left, right) => Some((
            with_session_timestamps(left, &[right], session_timezone),
            with_session_timestamps(right, &[left], session_timezone),
        )),
        None => None,
    }
}

/// Casts the TIMESTAMP_NTZ and TIMESTAMP values of values that mix them in the same position to
/// TIMESTAMP in the session time zone, leaving the other positions to type coercion.
fn cast_session_timestamps(
    values: Vec<expr::Expr>,
    types: &[DataType],
    session_timezone: &Arc<str>,
) -> Vec<expr::Expr> {
    let mixed = types.iter().enumerate().any(|(i, left)| {
        types[i + 1..]
            .iter()
            .any(|right| mixes_timestamp_ntz(left, right))
    });
    if !mixed {
        return values;
    }
    values
        .into_iter()
        .zip(types)
        .enumerate()
        .map(|(i, (value, data_type))| {
            let others = types
                .iter()
                .enumerate()
                .filter_map(|(j, other)| (j != i).then_some(other))
                .collect::<Vec<_>>();
            let target = with_session_timestamps(data_type, &others, session_timezone);
            if &target == data_type {
                value
            } else {
                cast_struct_for_coercion(value, data_type, &target, false)
            }
        })
        .collect()
}

/// Whether two types mix TIMESTAMP_NTZ and TIMESTAMP values in the same position, whatever their
/// other positions are.
fn mixes_timestamp_ntz(left: &DataType, right: &DataType) -> bool {
    match (
        unwrap_dictionary_and_ree(left),
        unwrap_dictionary_and_ree(right),
    ) {
        (DataType::Timestamp(_, None), DataType::Timestamp(_, Some(_)))
        | (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, None)) => true,
        (
            DataType::List(left)
            | DataType::LargeList(left)
            | DataType::FixedSizeList(left, _)
            | DataType::ListView(left)
            | DataType::LargeListView(left),
            DataType::List(right)
            | DataType::LargeList(right)
            | DataType::FixedSizeList(right, _)
            | DataType::ListView(right)
            | DataType::LargeListView(right),
        )
        | (DataType::Map(left, _), DataType::Map(right, _)) => {
            mixes_timestamp_ntz(left.data_type(), right.data_type())
        }
        (DataType::Union(left_fields, left_mode), DataType::Union(right_fields, right_mode))
            if left_mode == right_mode && left_fields.len() == right_fields.len() =>
        {
            left_fields
                .iter()
                .zip(right_fields.iter())
                .all(|((lid, _), (rid, _))| lid == rid)
                && left_fields
                    .iter()
                    .zip(right_fields.iter())
                    .any(|((_, lf), (_, rf))| mixes_timestamp_ntz(lf.data_type(), rf.data_type()))
        }
        (DataType::Struct(left), DataType::Struct(right)) if left.len() == right.len() => {
            if struct_names_same_unique_set(left, right) {
                let right_by_name: BTreeMap<&str, &FieldRef> =
                    right.iter().map(|f| (f.name().as_str(), f)).collect();
                left.iter().any(|left| {
                    right_by_name
                        .get(left.name().as_str())
                        .is_some_and(|right| {
                            mixes_timestamp_ntz(left.data_type(), right.data_type())
                        })
                })
            } else {
                left.iter()
                    .zip(right.iter())
                    .any(|(left, right)| mixes_timestamp_ntz(left.data_type(), right.data_type()))
            }
        }
        _ => false,
    }
}

/// The type with its TIMESTAMP values, and the TIMESTAMP_NTZ values in the positions where another
/// type has TIMESTAMP values, as TIMESTAMP in the session time zone.
fn with_session_timestamps(
    data_type: &DataType,
    others: &[&DataType],
    session_timezone: &Arc<str>,
) -> DataType {
    let field = |field: &FieldRef, others: &[&DataType], promote_nullable: bool| {
        let data_type = with_session_timestamps(field.data_type(), others, session_timezone);
        let mut metadata = field.metadata().clone();
        if &data_type != field.data_type() {
            merge_ree_metadata(field.data_type(), &mut metadata);
        }
        let nullable = field.is_nullable()
            || (promote_nullable
                && !matches!(
                    data_type,
                    DataType::Dictionary(..) | DataType::RunEndEncoded(..)
                )
                && &data_type != field.data_type()
                && unpacked_values_nullable(field.data_type()));
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(data_type)
                .with_nullable(nullable)
                .with_metadata(metadata),
        )
    };
    fn elements<'a>(others: &[&'a DataType]) -> Vec<&'a DataType> {
        others
            .iter()
            .filter_map(|other| match unwrap_dictionary_and_ree(other) {
                DataType::List(inner)
                | DataType::LargeList(inner)
                | DataType::FixedSizeList(inner, _)
                | DataType::ListView(inner)
                | DataType::LargeListView(inner)
                | DataType::Map(inner, _) => Some(inner.data_type()),
                _ => None,
            })
            .collect()
    }
    match unwrap_dictionary_and_ree(data_type) {
        DataType::Timestamp(_, Some(_)) => session_timestamp_type(session_timezone),
        DataType::Timestamp(_, None)
            if others.iter().any(|other| {
                matches!(
                    unwrap_dictionary_and_ree(other),
                    DataType::Timestamp(_, Some(_))
                )
            }) =>
        {
            session_timestamp_type(session_timezone)
        }
        DataType::List(inner) => DataType::List(field(inner, &elements(others), true)),
        DataType::LargeList(inner) => DataType::LargeList(field(inner, &elements(others), true)),
        DataType::FixedSizeList(inner, size) => {
            DataType::FixedSizeList(field(inner, &elements(others), true), *size)
        }
        DataType::ListView(inner) => DataType::ListView(field(inner, &elements(others), true)),
        DataType::LargeListView(inner) => {
            DataType::LargeListView(field(inner, &elements(others), true))
        }
        DataType::Map(inner, sorted) => {
            if let DataType::Struct(kv) = inner.data_type()
                && let [k, v] = kv.as_ref()
            {
                let (other_keys, other_vals): (Vec<&DataType>, Vec<&DataType>) = others
                    .iter()
                    .filter_map(|other| match unwrap_dictionary_and_ree(other) {
                        DataType::Map(other_entries, _) => match other_entries.data_type() {
                            DataType::Struct(other_kv) => match other_kv.as_ref() {
                                [ok, ov] => Some((ok.data_type(), ov.data_type())),
                                _ => None,
                            },
                            _ => None,
                        },
                        _ => None,
                    })
                    .unzip();
                let entries_dt = DataType::Struct(
                    vec![field(k, &other_keys, false), field(v, &other_vals, true)].into(),
                );
                DataType::Map(
                    Arc::new(inner.as_ref().clone().with_data_type(entries_dt)),
                    *sorted,
                )
            } else {
                DataType::Map(field(inner, &elements(others), false), *sorted)
            }
        }
        DataType::Union(fields, mode) => {
            let (ids, new_fields): (Vec<i8>, Vec<FieldRef>) = fields
                .iter()
                .enumerate()
                .map(|(i, (type_id, inner))| {
                    let others = others
                        .iter()
                        .filter_map(|other| match unwrap_dictionary_and_ree(other) {
                            DataType::Union(other_fields, other_mode)
                                if other_mode == mode
                                    && other_fields.len() == fields.len()
                                    && other_fields
                                        .iter()
                                        .zip(fields.iter())
                                        .all(|((oid, _), (fid, _))| oid == fid) =>
                            {
                                other_fields.iter().nth(i).map(|(_, f)| f.data_type())
                            }
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    (type_id, field(inner, &others, true))
                })
                .unzip();
            UnionFields::try_new(ids, new_fields)
                .map(|uf| DataType::Union(uf, *mode))
                .unwrap_or_else(|_| data_type.clone())
        }
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .enumerate()
                .map(|(i, inner)| {
                    let others = others
                        .iter()
                        .filter_map(|other| match unwrap_dictionary_and_ree(other) {
                            DataType::Struct(other)
                                if struct_names_same_unique_set(fields, other) =>
                            {
                                other
                                    .iter()
                                    .find(|other| other.name() == inner.name())
                                    .map(|other| other.data_type())
                            }
                            DataType::Struct(other) if other.len() == fields.len() => {
                                other.get(i).map(|other| other.data_type())
                            }
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    field(inner, &others, true)
                })
                .collect(),
        ),
        _ => unwrap_ree_data_type(data_type),
    }
}

/// Casts a value to its common type with TIMESTAMP_NTZ and TIMESTAMP values.
pub(crate) fn cast_to_common_timestamp_type(
    value: expr::Expr,
    data_type: &DataType,
    target: &DataType,
    session_timezone: &Arc<str>,
) -> expr::Expr {
    match unwrap_dictionary_and_ree(data_type) {
        DataType::Timestamp(_, _) => cast_to_session_timestamp(value, data_type, session_timezone),
        DataType::Date32 | DataType::Date64
            if matches!(target, DataType::Timestamp(_, Some(_))) =>
        {
            cast_to_session_timestamp(value, data_type, session_timezone)
        }
        _ if data_type == target => value,
        _ => cast_struct_for_coercion(value, data_type, target, false),
    }
}

/// Casts a column/field expression to its common type with TIMESTAMP_NTZ and TIMESTAMP values,
/// preserving non-type metadata from `field`.
pub(crate) fn cast_to_common_timestamp_type_with_field(
    value: expr::Expr,
    field: &Field,
    target: &DataType,
    session_timezone: &Arc<str>,
) -> expr::Expr {
    let data_type = field.data_type();
    if data_type == target {
        return value;
    }
    let preserved_meta = sync_top_level_type_metadata(field.metadata(), &Default::default());
    let target_field = |metadata| {
        explicit_cast_target_field(
            target.clone(),
            cast_output_nullable(field, target),
            metadata,
        )
    };
    match (unwrap_dictionary_and_ree(data_type), target) {
        (DataType::Timestamp(_, _), _)
        | (DataType::Date32 | DataType::Date64, DataType::Timestamp(_, Some(_))) => {
            let converted = cast_to_session_timestamp(value, data_type, session_timezone);
            if preserved_meta.is_empty() {
                converted
            } else {
                expr::Expr::Cast(expr::Cast::new_from_field(
                    Box::new(converted),
                    target_field(preserved_meta),
                ))
            }
        }
        _ if preserved_meta.is_empty() => cast_struct_for_coercion(value, data_type, target, false),
        _ => {
            cast_struct_for_coercion_to_field(value, data_type, target_field(preserved_meta), false)
        }
    }
}

/// Casts two arrays whose elements mix TIMESTAMP_NTZ and TIMESTAMP values to their common type.
pub(crate) fn coerce_timestamp_ntz_arrays(
    left: expr::Expr,
    right: expr::Expr,
    schema: &DFSchema,
    session_timezone: &Arc<str>,
) -> PlanResult<(expr::Expr, expr::Expr)> {
    let (left_type, right_type) = (left.get_type(schema)?, right.get_type(schema)?);
    let Some((left_target, right_target)) =
        session_timestamp_targets(&left_type, &right_type, session_timezone)
    else {
        return Ok((left, right));
    };
    Ok((
        cast_to_common_timestamp_type(left, &left_type, &left_target, session_timezone),
        cast_to_common_timestamp_type(right, &right_type, &right_target, session_timezone),
    ))
}

/// Casts an array and an element that mix TIMESTAMP_NTZ and TIMESTAMP values to their common type.
pub(crate) fn coerce_timestamp_ntz_array_element(
    array: expr::Expr,
    element: expr::Expr,
    schema: &DFSchema,
    session_timezone: &Arc<str>,
) -> PlanResult<(expr::Expr, expr::Expr)> {
    let array_type = array.get_type(schema)?;
    let (DataType::List(field)
    | DataType::LargeList(field)
    | DataType::FixedSizeList(field, _)
    | DataType::ListView(field)
    | DataType::LargeListView(field)) = unwrap_dictionary_and_ree(&array_type)
    else {
        return Ok((array, element));
    };
    let element_type = element.get_type(schema)?;
    let Some((target, element_target)) =
        session_timestamp_targets(field.data_type(), &element_type, session_timezone)
    else {
        return Ok((array, element));
    };
    let field = Arc::new(field.as_ref().clone().with_data_type(target));
    let array_target = match unwrap_dictionary_and_ree(&array_type) {
        DataType::LargeList(_) => DataType::LargeList(field),
        DataType::FixedSizeList(_, size) => DataType::FixedSizeList(field, *size),
        DataType::ListView(_) => DataType::ListView(field),
        DataType::LargeListView(_) => DataType::LargeListView(field),
        _ => DataType::List(field),
    };
    Ok((
        cast_struct_for_coercion(array, &array_type, &array_target, false),
        cast_to_common_timestamp_type(element, &element_type, &element_target, session_timezone),
    ))
}

/// Labels a TIMESTAMP value with the session time zone, in which Spark reads its fields.
pub(crate) fn with_session_timezone_label(
    value: expr::Expr,
    schema: &DFSchema,
    session_timezone: &Arc<str>,
) -> PlanResult<expr::Expr> {
    let raw_type = value.get_type(schema)?;
    let leaf = unwrap_dictionary_and_ree(&raw_type);
    Ok(match leaf {
        DataType::Timestamp(unit, Some(timezone))
            if &raw_type != leaf || timezone != session_timezone =>
        {
            cast(
                value,
                DataType::Timestamp(*unit, Some(Arc::clone(session_timezone))),
            )
        }
        _ => value,
    })
}

/// Coerces two comparison operands (including inside `NULLIF` and binary predicates) to their
/// common `TIME(p)` type, handling reordered unique-field structs by name, duplicate-field or
/// renamed structs positionally, non-ANSI string `TRY_CAST`, and sub-precision `TIME(p)` truncation.
pub(crate) fn coerce_time_comparison_operands(
    left: expr::Expr,
    right: expr::Expr,
    schema: &DFSchema,
    ansi_mode: bool,
    session_timezone_label: Option<&str>,
) -> DataFusionResult<(expr::Expr, expr::Expr)> {
    let (left, right, _, _) = coerce_time_comparison_operands_with_schemas(
        left,
        schema,
        right,
        schema,
        ansi_mode,
        session_timezone_label,
    )?;
    Ok((left, right))
}

/// Two-schema variant of [`coerce_time_comparison_operands`] for `IN` subqueries whose left and
/// right operands belong to separate logical plans, returning whether each side changed.
pub(crate) fn coerce_time_comparison_operands_with_schemas(
    left: expr::Expr,
    left_schema: &DFSchema,
    right: expr::Expr,
    right_schema: &DFSchema,
    ansi_mode: bool,
    session_timezone_label: Option<&str>,
) -> DataFusionResult<(expr::Expr, expr::Expr, bool, bool)> {
    let (_, left_field) = left.to_field(left_schema)?;
    let (_, right_field) = right.to_field(right_schema)?;
    let left_dt = left_field.data_type();
    let right_dt = right_field.data_type();
    if (!data_type_contains_time(left_dt) && !data_type_contains_time(right_dt))
        || left_dt == right_dt
    {
        return Ok((left, right, false, false));
    }
    let Some(common_dt) =
        comparison_coercion_with_session_timezone(left_dt, right_dt, session_timezone_label)
    else {
        return Ok((left, right, false, false));
    };
    if !data_type_contains_time(&common_dt)
        || !can_cast_struct_for_coercion(left_dt, &common_dt)
        || !can_cast_struct_for_coercion(right_dt, &common_dt)
    {
        return Ok((left, right, false, false));
    }
    let coerced_target = coerced_type_field(
        &Field::new("cmp", common_dt, true),
        &[left_field.as_ref(), right_field.as_ref()],
    )?;
    let coerce_side = |operand: expr::Expr,
                       src_field: &Field,
                       side_schema: &DFSchema|
     -> DataFusionResult<(expr::Expr, bool)> {
        if fields_have_same_logical_type(src_field, &coerced_target) {
            return Ok((operand, false));
        }
        if !ansi_mode && unwrap_dictionary_and_ree(src_field.data_type()).is_string() {
            let field = Arc::new(field_with_type_metadata("cast", &coerced_target, true));
            let casted =
                expr::Expr::TryCast(expr::TryCast::new_from_field(Box::new(operand), field));
            return Ok((
                truncate_time_expr_for_coercion_if_needed(casted, Some(src_field), &coerced_target),
                true,
            ));
        }
        let coerced =
            coerce_expr_to_target_field(operand, src_field, &coerced_target, side_schema)?;
        Ok((coerced, true))
    };
    let (left, left_changed) = coerce_side(left, left_field.as_ref(), left_schema)?;
    let (right, right_changed) = coerce_side(right, right_field.as_ref(), right_schema)?;
    Ok((left, right, left_changed, right_changed))
}

pub(crate) fn field_has_ansi_time_precision_narrowing(from: &Field, to: &Field) -> bool {
    let from_leaf = unwrap_encoded_field(from);
    let to_leaf = unwrap_encoded_field(to);
    if let (Some(fp), Some(tp)) = (
        field_time_precision(&from_leaf),
        field_time_precision(&to_leaf),
    ) {
        return fp > tp;
    }
    if sail_common_datafusion::schema::is_opaque_storage_field(from)
        || sail_common_datafusion::schema::is_opaque_storage_field(to)
    {
        return false;
    }
    match (from_leaf.data_type(), to_leaf.data_type()) {
        (
            DataType::List(f)
            | DataType::LargeList(f)
            | DataType::FixedSizeList(f, _)
            | DataType::ListView(f)
            | DataType::LargeListView(f),
            DataType::List(t)
            | DataType::LargeList(t)
            | DataType::FixedSizeList(t, _)
            | DataType::ListView(t)
            | DataType::LargeListView(t),
        ) => field_has_ansi_time_precision_narrowing(f, t),
        (DataType::Map(fe, _), DataType::Map(te, _)) => {
            field_has_ansi_time_precision_narrowing(fe, te)
        }
        (DataType::Struct(ff), DataType::Struct(tf)) if ff.len() == tf.len() => {
            if let Some(by_name) = struct_fields_by_name(tf, ff, has_unique_field_names(tf)) {
                tf.iter().any(|t| {
                    by_name
                        .get(t.name().as_str())
                        .is_some_and(|f| field_has_ansi_time_precision_narrowing(f, t))
                })
            } else {
                ff.iter()
                    .zip(tf.iter())
                    .any(|(f, t)| field_has_ansi_time_precision_narrowing(f, t))
            }
        }
        _ => false,
    }
}

/// Coerces a map subscript lookup key expression (`m[k]`) to the map's `TIME(p)` key field
/// following Spark's `GetMapValue` rules: rejects narrowing `TIME(q) -> TIME(p)` (`q > p`) in
/// ANSI mode with `[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]`, and truncates extra fractional
/// digits to precision `p` in non-ANSI mode (or when casting from `STRING`).
pub(crate) fn coerce_map_lookup_key(
    map_type: &DataType,
    key_expr: expr::Expr,
    expr_display: &str,
    key_display: &str,
    schema: &DFSchema,
    config: &PlanConfig,
    formatter: &dyn PlanFormatter,
) -> PlanResult<expr::Expr> {
    let DataType::Map(entries, _) = map_type else {
        return Ok(key_expr);
    };
    let DataType::Struct(kv) = entries.data_type() else {
        return Ok(key_expr);
    };
    let [map_key_field, _] = kv.as_ref() else {
        return Ok(key_expr);
    };
    let (_, lookup_field) = key_expr.to_field(schema)?;
    if !data_type_contains_time(map_key_field.data_type())
        && !data_type_contains_time(lookup_field.data_type())
    {
        return Ok(key_expr);
    }
    if config.ansi_mode
        && field_has_ansi_time_precision_narrowing(lookup_field.as_ref(), map_key_field.as_ref())
    {
        let req_ty = formatter
            .field_to_simple_string(map_key_field.as_ref())?
            .to_ascii_uppercase();
        let got_ty = formatter
            .field_to_simple_string(lookup_field.as_ref())?
            .to_ascii_uppercase();
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{expr_display}\" due to \
             data type mismatch: The second parameter requires the \"{req_ty}\" type, however \
             \"{key_display}\" has the type \"{got_ty}\"."
        )));
    }
    let tz_label = config.session_timezone_label();
    if !data_type_contains_time(map_key_field.data_type())
        || comparison_coercion_with_session_timezone(
            map_key_field.data_type(),
            lookup_field.data_type(),
            Some(tz_label.as_ref()),
        )
        .is_none()
        || !can_cast_struct_for_coercion(lookup_field.data_type(), map_key_field.data_type())
    {
        return Ok(key_expr);
    }
    let nullable = lookup_field.is_nullable()
        || cast_output_nullable(lookup_field.as_ref(), map_key_field.data_type());
    let target_key_field = map_key_field.as_ref().clone().with_nullable(nullable);
    if fields_have_same_logical_type(lookup_field.as_ref(), &target_key_field) {
        return Ok(key_expr);
    }
    if !config.ansi_mode && unwrap_dictionary_and_ree(lookup_field.data_type()).is_string() {
        let field = Arc::new(field_with_type_metadata("cast", &target_key_field, true));
        let casted = expr::Expr::TryCast(expr::TryCast::new_from_field(Box::new(key_expr), field));
        return Ok(truncate_time_expr_for_coercion_if_needed(
            casted,
            Some(lookup_field.as_ref()),
            &target_key_field,
        ));
    }
    Ok(coerce_expr_to_target_field(
        key_expr,
        lookup_field.as_ref(),
        &target_key_field,
        schema,
    )?)
}

/// Controls how [`widen_time_types`] handles `STRING` mixed with `TIME(0..9)` or other non-nested
/// scalars across collection functions and constructors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TimeStringCoercion {
    /// Strict `TIME` widening only: never coerces `STRING` with `TIME` or other scalars.
    RejectString,
    /// Non-ANSI Spark `findWiderTypeForTwo`: promotes `STRING + TIME(p)` (and `STRING` with
    /// compatible non-nested atomic types) to `STRING`.
    PromoteToString,
    /// ANSI Spark `findWiderTypeForTwo`: promotes `STRING + TIME(p)` to `TIME(p)` (marking nested
    /// container elements nullable and rejecting direct `Map` keys where casting can produce NULL).
    PromoteToTime,
}

/// Returns `true` when casting `src_dt` to `target_dt` promotes a `STRING` leaf to a non-string,
/// non-binary target (mirroring Spark's `Cast.forceNullable` for ANSI map keys).
pub(crate) fn is_nullable_string_key_promotion(src_dt: &DataType, target_dt: &DataType) -> bool {
    let src = unwrap_dictionary_and_ree(src_dt);
    let dst = unwrap_dictionary_and_ree(target_dt);
    src.is_string()
        && !dst.is_string()
        && !matches!(
            dst,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
        )
}

/// Returns `true` when `src -> dst` promotes any direct map key from `STRING` to a non-string,
/// non-binary type (recursing into nested containers and matching `Struct` fields by name).
pub(crate) fn contains_nullable_map_key_promotion(
    src: &DataType,
    dst: &DataType,
    is_key: bool,
) -> bool {
    if is_key && is_nullable_string_key_promotion(src, dst) {
        return true;
    }
    match (
        unwrap_dictionary_and_ree(src),
        unwrap_dictionary_and_ree(dst),
    ) {
        (l_list, r_list)
            if let (Some(lf), Some(rf)) =
                (list_element_field(l_list), list_element_field(r_list)) =>
        {
            contains_nullable_map_key_promotion(lf.data_type(), rf.data_type(), false)
        }
        (DataType::Struct(sf), DataType::Struct(tf)) if sf.len() == tf.len() => {
            if let Some(by_name) = struct_fields_by_name(tf, sf, has_unique_field_names(tf)) {
                tf.iter().any(|t| {
                    by_name.get(t.name().as_str()).is_some_and(|s| {
                        contains_nullable_map_key_promotion(s.data_type(), t.data_type(), false)
                    })
                })
            } else {
                sf.iter().zip(tf.iter()).any(|(s, t)| {
                    contains_nullable_map_key_promotion(s.data_type(), t.data_type(), false)
                })
            }
        }
        (DataType::Map(se, _), DataType::Map(te, _)) => {
            if let (DataType::Struct(skv), DataType::Struct(tkv)) = (se.data_type(), te.data_type())
                && let ([sk, sv], [tk, tv]) = (skv.as_ref(), tkv.as_ref())
            {
                contains_nullable_map_key_promotion(sk.data_type(), tk.data_type(), true)
                    || contains_nullable_map_key_promotion(sv.data_type(), tv.data_type(), false)
            } else {
                false
            }
        }
        (DataType::Union(sf, sm), DataType::Union(tf, tm))
            if sm == tm
                && sf.len() == tf.len()
                && sf.iter().zip(tf.iter()).all(|((l, _), (r, _))| l == r) =>
        {
            sf.iter().zip(tf.iter()).any(|((_, s), (_, t))| {
                contains_nullable_map_key_promotion(s.data_type(), t.data_type(), false)
            })
        }
        _ => false,
    }
}

fn field_cast_may_produce_null(
    src: &DataType,
    dst: &DataType,
    string_mode: TimeStringCoercion,
) -> bool {
    if !matches!(dst, DataType::Dictionary(..) | DataType::RunEndEncoded(..))
        && sail_common_datafusion::data_type::unpacked_values_nullable(src)
    {
        return true;
    }
    string_mode == TimeStringCoercion::PromoteToTime && is_nullable_string_key_promotion(src, dst)
}

fn data_type_contains_union(data_type: &DataType) -> bool {
    match unwrap_dictionary_and_ree(data_type) {
        DataType::Union(_, _) => true,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _) => data_type_contains_union(f.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|f| data_type_contains_union(f.data_type())),
        _ => false,
    }
}

fn widen_common_leaf_pair(
    left: &DataType,
    right: &DataType,
    string_mode: TimeStringCoercion,
    session_timezone: Option<&str>,
) -> Option<DataType> {
    if left.is_nested()
        || right.is_nested()
        || matches!(left, DataType::Dictionary(..))
        || matches!(right, DataType::Dictionary(..))
    {
        return None;
    }
    if left == right {
        return Some(left.clone());
    }
    if let Some(dt) = binary_numeric_coercion(left, right)
        .or_else(|| values_temporal_coercion(left, right, session_timezone))
        .or_else(|| string_coercion(left, right))
        .or_else(|| pure_binary_coercion(left, right))
    {
        return Some(dt);
    }
    let (string_dt, other) = match (left, right) {
        (s, o) if s.is_string() => (s, o),
        (o, s) if s.is_string() => (s, o),
        _ => return None,
    };
    match string_mode {
        TimeStringCoercion::RejectString => None,
        TimeStringCoercion::PromoteToString => match other {
            _ if other.is_numeric() => Some(string_dt.clone()),
            DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _) => Some(string_dt.clone()),
            _ => None,
        },
        TimeStringCoercion::PromoteToTime => match other {
            DataType::UInt64 => Some(DataType::UInt64),
            _ if other.is_integer() => Some(DataType::Int64),
            _ if other.is_numeric() => Some(DataType::Float64),
            DataType::Boolean => Some(DataType::Boolean),
            DataType::Date32 | DataType::Date64 => Some(other.clone()),
            DataType::Time32(_) | DataType::Time64(_) => time_coercion(other, other),
            DataType::Timestamp(u, tz) => {
                let unit = match u {
                    TimeUnit::Nanosecond => TimeUnit::Nanosecond,
                    _ => TimeUnit::Microsecond,
                };
                let target_tz = tz.as_ref().map(|existing| {
                    session_timezone.map_or_else(|| Arc::clone(existing), Arc::from)
                });
                Some(DataType::Timestamp(unit, target_tz))
            }
            DataType::Binary => Some(
                if matches!(string_dt, DataType::LargeUtf8 | DataType::Utf8View) {
                    DataType::LargeBinary
                } else {
                    DataType::Binary
                },
            ),
            DataType::LargeBinary => Some(DataType::LargeBinary),
            DataType::BinaryView => Some(DataType::BinaryView),
            _ => None,
        },
    }
}

/// Widens a slice of data types recursively across `TIME(0..9)` precisions and matching container
/// structures (`List`/`LargeList`/`FixedSizeList`/`ListView`/`LargeListView`, `Struct`, `Map`,
/// `Union`, `Null`) under `string_mode`.
///
/// `DataType::Null` inputs are ignored (returning `Some(DataType::Null)` if all non-empty inputs
/// are `Null`, or `None` for an empty slice). Matching `Struct` inputs always preserve the first
/// non-null struct's field order, aligning remaining structs positionally (including duplicate-name
/// structs) or by unique field name. In non-ANSI (`PromoteToString`) mode, string-first ordering is
/// applied only at non-container leaves so non-associative combinations like `TIME + DATE + STRING`
/// widen cleanly without perturbing outer struct field order.
pub(crate) fn widen_common_type(
    types: &[&DataType],
    string_mode: TimeStringCoercion,
    session_timezone: Option<&str>,
) -> Option<DataType> {
    if types.is_empty() {
        return None;
    }
    let raw_non_null: Vec<&DataType> = types
        .iter()
        .copied()
        .filter(|dt| !unwrap_dictionary_and_ree(dt).is_null())
        .collect();
    let Some((raw_first, raw_rest)) = raw_non_null.split_first() else {
        return Some(DataType::Null);
    };
    if matches!(unwrap_dictionary_and_ree(raw_first), DataType::Union(_, _))
        && raw_rest.iter().all(|dt| dt == raw_first)
    {
        return Some((*raw_first).clone());
    }
    let non_null: Vec<&DataType> = raw_non_null
        .iter()
        .map(|dt| unwrap_dictionary_and_ree(dt))
        .collect();
    let Some((first, rest)) = non_null.split_first() else {
        return Some(DataType::Null);
    };
    if rest.iter().all(|dt| dt == first) {
        return Some((*first).clone());
    }

    // Matching list containers: recurse n-ary on element fields.
    if non_null.iter().all(|dt| list_element_field(dt).is_some()) {
        let elem_fields: Vec<&FieldRef> = non_null
            .iter()
            .map(|dt| list_element_field(dt))
            .collect::<Option<Vec<_>>>()?;
        let first_elem = elem_fields.first()?;
        let elem_types: Vec<&DataType> = elem_fields.iter().map(|f| f.data_type()).collect();
        let elem = widen_common_type(&elem_types, string_mode, session_timezone)?;
        let nullable = elem_fields.iter().any(|f| {
            f.is_nullable() || field_cast_may_produce_null(f.data_type(), &elem, string_mode)
        });
        let field = Arc::new(Field::new(first_elem.name(), elem, nullable));
        return Some(
            if non_null
                .iter()
                .any(|dt| matches!(dt, DataType::LargeList(_)))
            {
                DataType::LargeList(field)
            } else if non_null
                .iter()
                .any(|dt| matches!(dt, DataType::LargeListView(_)))
            {
                DataType::LargeListView(field)
            } else if non_null
                .iter()
                .all(|dt| matches!(dt, DataType::ListView(_)))
            {
                DataType::ListView(field)
            } else if let DataType::FixedSizeList(_, sz) = first
                && rest
                    .iter()
                    .all(|dt| matches!(dt, DataType::FixedSizeList(_, s) if s == sz))
            {
                DataType::FixedSizeList(field, *sz)
            } else {
                DataType::List(field)
            },
        );
    }

    // Matching structs: preserve the first non-null struct's field order and recurse per field.
    if let DataType::Struct(first_fields) = first
        && rest.iter().all(|dt| matches!(dt, DataType::Struct(_)))
    {
        let first_unique = has_unique_field_names(first_fields);
        let mut struct_inputs: Vec<(&Fields, Option<BTreeMap<&str, &FieldRef>>)> =
            Vec::with_capacity(non_null.len());
        struct_inputs.push((first_fields, None));
        for dt in rest {
            let DataType::Struct(other_fields) = dt else {
                return None;
            };
            if other_fields.len() != first_fields.len() {
                return None;
            }
            if has_aligned_field_names(first_fields, other_fields) {
                struct_inputs.push((other_fields, None));
            } else {
                let by_name = struct_fields_by_name(first_fields, other_fields, first_unique)?;
                struct_inputs.push((other_fields, Some(by_name)));
            }
        }
        let fields = first_fields
            .iter()
            .enumerate()
            .map(|(i, first_child)| {
                let child_fields: Vec<&Field> = struct_inputs
                    .iter()
                    .map(|(other_fields, by_name)| {
                        by_name
                            .as_ref()
                            .map_or_else(
                                || other_fields.get(i),
                                |map| map.get(first_child.name().as_str()).copied(),
                            )
                            .map(AsRef::as_ref)
                    })
                    .collect::<Option<Vec<_>>>()?;
                let child_types: Vec<&DataType> =
                    child_fields.iter().map(|f| f.data_type()).collect();
                let dt = widen_common_type(&child_types, string_mode, session_timezone)?;
                let nullable = child_fields.iter().any(|f| {
                    f.is_nullable() || field_cast_may_produce_null(f.data_type(), &dt, string_mode)
                });
                Some(Arc::new(Field::new(first_child.name(), dt, nullable)))
            })
            .collect::<Option<Vec<_>>>()?;
        return Some(DataType::Struct(fields.into()));
    }

    // Matching maps: recurse n-ary on key and value fields.
    if let DataType::Map(first_entries, first_sorted) = first
        && rest.iter().all(|dt| matches!(dt, DataType::Map(_, _)))
    {
        let mut all_sorted = *first_sorted;
        let mut key_fields: Vec<&Field> = Vec::with_capacity(non_null.len());
        let mut val_fields: Vec<&Field> = Vec::with_capacity(non_null.len());
        for dt in &non_null {
            let DataType::Map(entries, sorted) = dt else {
                return None;
            };
            let DataType::Struct(kv) = entries.data_type() else {
                return None;
            };
            let [k, v] = kv.as_ref() else {
                return None;
            };
            all_sorted &= *sorted;
            key_fields.push(k.as_ref());
            val_fields.push(v.as_ref());
        }
        let first_k = key_fields.first()?;
        let first_v = val_fields.first()?;
        let key_types: Vec<&DataType> = key_fields.iter().map(|f| f.data_type()).collect();
        let val_types: Vec<&DataType> = val_fields.iter().map(|f| f.data_type()).collect();
        let k = widen_common_type(&key_types, string_mode, session_timezone)?;
        if string_mode == TimeStringCoercion::PromoteToTime
            && key_fields
                .iter()
                .any(|f| is_nullable_string_key_promotion(f.data_type(), &k))
        {
            return None;
        }
        let v = widen_common_type(&val_types, string_mode, session_timezone)?;
        let val_nullable = val_fields.iter().any(|f| {
            f.is_nullable() || field_cast_may_produce_null(f.data_type(), &v, string_mode)
        });
        let entries = Field::new(
            first_entries.name(),
            DataType::Struct(
                vec![
                    Arc::new(Field::new(first_k.name(), k, false)),
                    Arc::new(Field::new(first_v.name(), v, val_nullable)),
                ]
                .into(),
            ),
            false,
        );
        return Some(DataType::Map(Arc::new(entries), all_sorted));
    }

    // Matching unions: Arrow cannot cast across differing Union variant types, so only widen
    // unions whose mode, type IDs, physical variant types, and nested struct names already match
    // (allowing metadata-only precision widening such as `TIME(2)` + `TIME(4)`).
    if let DataType::Union(first_fields, first_mode) = first
        && rest.iter().all(|dt| {
            matches!(
                dt,
                DataType::Union(other_fields, other_mode)
                    if other_mode == first_mode
                        && other_fields.len() == first_fields.len()
                        && other_fields.iter().zip(first_fields.iter()).all(
                            |((oid, other_child), (fid, first_child))| {
                                oid == fid
                                    && other_child
                                        .data_type()
                                        .equals_datatype(first_child.data_type())
                                    && data_types_have_aligned_struct_names(
                                        other_child.data_type(),
                                        first_child.data_type(),
                                    )
                            }
                        )
            )
        })
    {
        return coerce_nested_type((*first).clone(), &non_null).ok();
    }

    // Non-container leaves: in non-ANSI mode, order string leaves before non-string leaves so
    // non-associative combinations like `TIME + DATE + STRING` widen cleanly to the widest string.
    let ordered: Vec<&DataType> =
        if string_mode == TimeStringCoercion::PromoteToString && non_null.len() > 2 {
            let (strings, non_strings): (Vec<&DataType>, Vec<&DataType>) =
                non_null.iter().copied().partition(|dt| dt.is_string());
            strings.into_iter().chain(non_strings).collect()
        } else {
            non_null
        };
    let (fold_first, fold_rest) = ordered.split_first()?;
    fold_rest.iter().try_fold((*fold_first).clone(), |acc, dt| {
        widen_common_leaf_pair(&acc, dt, string_mode, session_timezone)
    })
}

/// Widens two data types across `TIME(0..9)` precisions and matching container structures
/// (`List`/`LargeList`/`FixedSizeList`/`ListView`/`LargeListView`, `Struct`, `Map`, `Union`,
/// `Null`) under `string_mode`.
pub(crate) fn widen_time_types(
    left: &DataType,
    right: &DataType,
    string_mode: TimeStringCoercion,
    session_timezone: Option<&str>,
) -> Option<DataType> {
    widen_common_type(&[left, right], string_mode, session_timezone)
}

/// Casts `expr` to `target_type`, routing any struct-bearing conversion through
/// [`cast_struct_for_coercion_to_field`] so duplicate-field or reordered structs never suffer
/// silent field corruption from DataFusion's name-based struct cast.
pub(crate) fn cast_expr_preserving_structs(
    expr: expr::Expr,
    target_type: DataType,
    schema: &DFSchema,
) -> PlanResult<expr::Expr> {
    let (_, src_field) = expr.to_field(schema)?;
    if src_field.data_type() == &target_type {
        return Ok(expr);
    }
    let preserved_meta = sync_top_level_type_metadata(src_field.metadata(), &Default::default());
    let target_field = explicit_cast_target_field(
        target_type.clone(),
        cast_output_nullable(src_field.as_ref(), &target_type),
        preserved_meta,
    );
    Ok(cast_struct_for_coercion_to_field(
        expr,
        src_field.data_type(),
        target_field,
        false,
    ))
}

/// Coerces variadic values (such as `array(...)`, `map(...)`, or `coalesce(...)` arguments) when
/// at least one value contains `TIME(0..9)` and values differ in logical type (e.g. mixed
/// `TIME(p)` precisions or `STRUCT<TIME> + STRUCT<STRING>` in ANSI or non-ANSI mode).
pub(crate) fn coerce_time_values(
    arguments: Vec<expr::Expr>,
    schema: &DFSchema,
    ansi_mode: bool,
    session_timezone: Option<&str>,
) -> PlanResult<Vec<expr::Expr>> {
    let fields = arguments
        .iter()
        .map(|arg| arg.to_field(schema).map(|(_, f)| f))
        .collect::<Result<Vec<_>, _>>()?;
    if !fields
        .iter()
        .any(|f| data_type_contains_time(f.data_type()))
    {
        return Ok(arguments);
    }
    let non_null: Vec<&Field> = fields
        .iter()
        .filter(|f| !f.data_type().is_null())
        .map(AsRef::as_ref)
        .collect();
    let Some((first, rest)) = non_null.split_first() else {
        return Ok(arguments);
    };
    if rest.iter().all(|f| fields_have_same_logical_type(f, first)) {
        return Ok(arguments);
    }
    // Leave Arrow `Union` inputs to standard type coercion (`union_coercion`).
    if non_null
        .iter()
        .any(|f| data_type_contains_union(f.data_type()))
    {
        return Ok(arguments);
    }
    let string_mode = if ansi_mode {
        TimeStringCoercion::PromoteToTime
    } else {
        TimeStringCoercion::PromoteToString
    };
    let non_null_types: Vec<&DataType> = non_null.iter().map(|f| f.data_type()).collect();
    let Some(common_dt) = widen_common_type(&non_null_types, string_mode, session_timezone) else {
        return Err(PlanError::analysis(
            "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Input expressions should all be the same type.",
        ));
    };
    if !non_null
        .iter()
        .all(|f| can_cast_struct_for_coercion(f.data_type(), &common_dt))
    {
        return Ok(arguments);
    }
    let target_field = coerced_type_field(&Field::new("cast", common_dt, true), &non_null)?;
    arguments
        .into_iter()
        .zip(fields)
        .map(|(arg, src_field)| {
            if src_field.data_type().is_null()
                || fields_have_same_logical_type(src_field.as_ref(), &target_field)
            {
                return Ok(arg);
            }
            Ok(coerce_expr_to_target_field(
                arg,
                src_field.as_ref(),
                &target_field,
                schema,
            )?)
        })
        .collect()
}

fn can_implicit_cast_with_time_inner(from: &Field, to: &Field, is_map_key: bool) -> bool {
    let from_leaf = unwrap_encoded_field(from);
    let to_leaf = unwrap_encoded_field(to);
    if from_leaf.data_type().is_null() {
        return true;
    }
    let is_time = |dt: &DataType| matches!(dt, DataType::Time32(_) | DataType::Time64(_));
    match (from_leaf.data_type(), to_leaf.data_type()) {
        (f, t) if is_time(f) && is_time(t) => true,
        (f, t) if f.is_string() && is_time(t) => !is_map_key,
        (f, t) if is_time(f) && t.is_string() => true,
        (f, DataType::Timestamp(u, _)) if is_time(f) => {
            !(field_time_precision(&from_leaf).is_some_and(|p| p > 6) && *u != TimeUnit::Nanosecond)
        }
        (DataType::Timestamp(u, _), t) if is_time(t) => {
            !(*u == TimeUnit::Nanosecond && field_time_precision(&to_leaf).is_some_and(|p| p < 9))
        }
        (f_list, t_list)
            if let (Some(f), Some(t)) =
                (list_element_field(f_list), list_element_field(t_list)) =>
        {
            (t.is_nullable()
                || (!f.is_nullable()
                    && !is_nullable_string_key_promotion(f.data_type(), t.data_type())))
                && can_implicit_cast_with_time_inner(f, t, false)
        }
        (DataType::Map(fe, _), DataType::Map(te, _)) => {
            if let (DataType::Struct(fkv), DataType::Struct(tkv)) = (fe.data_type(), te.data_type())
                && let ([fk, fv], [tk, tv]) = (fkv.as_ref(), tkv.as_ref())
            {
                (tv.is_nullable()
                    || (!fv.is_nullable()
                        && !is_nullable_string_key_promotion(fv.data_type(), tv.data_type())))
                    && can_implicit_cast_with_time_inner(fk, tk, true)
                    && can_implicit_cast_with_time_inner(fv, tv, false)
            } else {
                false
            }
        }
        (DataType::Struct(ff), DataType::Struct(tf))
            if ff.len() == tf.len()
                && can_cast_struct_for_coercion(from_leaf.data_type(), to_leaf.data_type()) =>
        {
            if let Some(by_name) = struct_fields_by_name(tf, ff, has_unique_field_names(tf)) {
                tf.iter().all(|t| {
                    by_name
                        .get(t.name().as_str())
                        .is_some_and(|f| can_implicit_cast_with_time_inner(f, t, false))
                })
            } else {
                ff.iter()
                    .zip(tf.iter())
                    .all(|(f, t)| can_implicit_cast_with_time_inner(f, t, false))
            }
        }
        (f, t) if !is_time(f) && !is_time(t) => f.equals_datatype(t),
        _ => false,
    }
}

/// Returns `true` when Spark's `ImplicitTypeCasts` permits implicitly casting `from` to `to`
/// where at least one side contains `TIME(p)` (after ANSI precision-narrowing checks).
pub(crate) fn can_implicit_cast_with_time(from: &Field, to: &Field) -> bool {
    can_implicit_cast_with_time_inner(from, to, false)
}

/// Widens a map and lookup key (`element_at` / `try_element_at`) to their common `TIME(p)` key
/// type without string promotion, preserving non-nullable map keys and rejecting incompatible
/// key types (such as `STRING + TIME`) with `[DATATYPE_MISMATCH.MAP_FUNCTION_DIFF_TYPES]`.
pub(crate) fn widen_time_map_element(
    map: expr::Expr,
    key: expr::Expr,
    schema: &DFSchema,
    session_timezone: Option<&str>,
    fn_name: &str,
) -> PlanResult<(expr::Expr, expr::Expr)> {
    let (_, map_field) = map.to_field(schema)?;
    let (_, key_field) = key.to_field(schema)?;
    let map_dt = unwrap_dictionary_and_ree(map_field.data_type());
    let DataType::Map(entries, sorted) = map_dt else {
        return Ok((map, key));
    };
    let DataType::Struct(kv) = entries.data_type() else {
        return Ok((map, key));
    };
    let [map_key_field, map_val_field] = kv.as_ref() else {
        return Ok((map, key));
    };
    if !data_type_contains_time(map_key_field.data_type())
        && !data_type_contains_time(key_field.data_type())
    {
        return Ok((map, key));
    }
    if map_key_field.data_type().is_null()
        || key_field.data_type().is_null()
        || map_key_field.data_type() == key_field.data_type()
    {
        return Ok((map, key));
    }
    let Some(common_key_dt) = widen_time_types(
        map_key_field.data_type(),
        key_field.data_type(),
        TimeStringCoercion::RejectString,
        session_timezone,
    ) else {
        return Err(PlanError::analysis(format!(
            "[DATATYPE_MISMATCH.MAP_FUNCTION_DIFF_TYPES] Input to `{fn_name}` has incompatible \
             types: [{}, {}]",
            map_field.data_type(),
            key_field.data_type()
        )));
    };
    let target_map_key = Arc::new(
        coerced_type_field(
            &Field::new(map_key_field.name(), common_key_dt.clone(), false),
            &[map_key_field.as_ref(), key_field.as_ref()],
        )?
        .with_nullable(false),
    );
    let target_lookup_key = coerced_type_field(
        &Field::new(
            key_field.name(),
            common_key_dt,
            key_field.is_nullable() || unpacked_values_nullable(key_field.data_type()),
        ),
        &[map_key_field.as_ref(), key_field.as_ref()],
    )?;
    let target_map_val = unwrap_field_time_encodings(map_val_field);
    let target_entries = Arc::new(
        entries
            .as_ref()
            .clone()
            .with_data_type(DataType::Struct(
                vec![Arc::clone(&target_map_key), Arc::clone(&target_map_val)].into(),
            ))
            .with_nullable(false),
    );
    let target_map_dt = DataType::Map(target_entries, *sorted);
    let map = if map_field.data_type() != &target_map_dt
        && can_cast_struct_for_coercion(map_field.data_type(), &target_map_dt)
    {
        let native_map_cast_ok = if datafusion_common::nested_struct::requires_nested_struct_cast(
            map_field.data_type(),
            &target_map_dt,
        ) {
            datafusion_common::nested_struct::validate_data_type_compatibility(
                "",
                map_field.data_type(),
                &target_map_dt,
            )
            .is_ok()
        } else {
            datafusion::arrow::compute::can_cast_types(map_field.data_type(), &target_map_dt)
        };
        if native_map_cast_ok {
            cast_expr_preserving_structs(map, target_map_dt, schema)?
        } else {
            use sail_common_datafusion::udf::{MetadataPreservingScalarUdf, MetadataShape};
            use sail_function::scalar::map::map_from::MapFromArrays;
            use sail_function::scalar::map::map_keys::MapKeys;

            let keys = ScalarUDF::from(MapKeys::new()).call(vec![map.clone()]);
            let keys_elem = Arc::new(target_map_key.as_ref().clone().with_nullable(true));
            let keys = cast_expr_preserving_structs(keys, DataType::List(keys_elem), schema)?;
            let vals = MetadataPreservingScalarUdf::wrap(
                datafusion::functions_nested::map_values::map_values_udf(),
                MetadataShape::MapValues,
            )
            .call(vec![map]);
            let vals_elem = Arc::new(target_map_val.as_ref().clone().with_nullable(true));
            let vals = cast_expr_preserving_structs(vals, DataType::List(vals_elem), schema)?;
            ScalarUDF::from(MapFromArrays::new(false)).call(vec![keys, vals])
        }
    } else {
        map
    };
    let key = if key_field.data_type() != target_lookup_key.data_type()
        && can_cast_struct_for_coercion(key_field.data_type(), target_lookup_key.data_type())
    {
        coerce_expr_to_target_field(key, key_field.as_ref(), &target_lookup_key, schema)?
    } else {
        key
    };
    Ok((map, key))
}
