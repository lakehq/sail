// SPDX-License-Identifier: Apache-2.0

//! Single authoritative temporal cast lowerer and session-timezone expression rewriter shared
//! by `sail-logical-optimizer`, `sail-logical-plan`, and `sail-plan`.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, IntervalUnit, TimeUnit};
use datafusion_common::config::ConfigOptions;
use datafusion_common::nested_struct::requires_nested_struct_cast;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DFSchema, Result, ScalarValue, internal_err};
use datafusion_expr::expr::{Cast, ScalarFunction, TryCast};
use datafusion_expr::{
    BinaryExpr, Expr, ExprSchemable, Operator, ScalarUDF, ScalarUDFImpl, cast, lit, when,
};
use sail_common::datetime::calendar::{MILLIS_PER_DAY, ticks_per_second, unit_rank};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::spec::{DayTimeIntervalField, SparkIntervalMetadata};
use sail_common_datafusion::array::record_batch::normalize_field_timestamps_to_utc;
use sail_common_datafusion::array::transform::match_reordered_struct_fields;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::metadata::{
    SAIL_TIME_PRECISION_METADATA_KEY, field_spark_interval_metadata, field_time_precision,
    field_time_precision_metadata_raw, field_with_time_precision,
};
use sail_common_datafusion::session::time_zone::SparkSessionTimeZone;

use crate::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use crate::scalar::conversion::float_to_decimal::FloatToDecimal;
use crate::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use crate::scalar::datetime::convert_tz::{
    ConvertTz, ConvertTzMode, bijective_monotone_local_ticks, date_utc_bounds_ticks,
};
use crate::scalar::datetime::date::Date;
use crate::scalar::datetime::interval::{CalendarInterval, DayTimeInterval, YearMonthInterval};
use crate::scalar::datetime::time::{Time, time_data_type_for_precision};
use crate::scalar::datetime::timestamp::{NumericTimestampMode, Timestamp};
use crate::scalar::datetime::timestamp_cast::{
    ContainerTemporalCast, TimestampUnitDownscale, cast_timestamp_ltz_to_ntz,
    cast_timestamp_ntz_to_ltz,
};
use crate::scalar::datetime::timestamp_numeric::{TimeToNumeric, TimestampToNumeric};
use crate::scalar::datetime::utils::common::make_timestamp_scalar;

/// Metadata for a 1-argument Sail cast UDF, separating explicit `TRY_CAST` from non-ANSI
/// null-on-error `CAST`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CastUdfInfo {
    pub is_try: bool,
    pub null_on_error: bool,
}

/// Classifies a 1-argument Sail cast UDF without duplicating downcast tables across crates.
pub fn cast_udf_info(func: &dyn ScalarUDFImpl) -> Option<CastUdfInfo> {
    if let Some(f) = func.downcast_ref::<FloatToDecimal>() {
        let safe = f.null_on_overflow();
        Some(CastUdfInfo {
            is_try: safe,
            null_on_error: safe,
        })
    } else if func.is::<CastStringToInt32>() {
        Some(CastUdfInfo {
            is_try: false,
            null_on_error: true,
        })
    } else if let Some(f) = func.downcast_ref::<Timestamp>() {
        let is_try = f.is_try() || f.null_on_overflow();
        Some(CastUdfInfo {
            is_try,
            null_on_error: is_try
                || !f.ansi_mode()
                || f.numeric_mode() != NumericTimestampMode::Ansi,
        })
    } else if func.is::<TimestampUnitDownscale>()
        || func.is::<ToUtf8>()
        || func.is::<ToLargeUtf8>()
        || func.is::<ToUtf8View>()
    {
        Some(CastUdfInfo {
            is_try: false,
            null_on_error: false,
        })
    } else if let Some(f) = func.downcast_ref::<TimestampToNumeric>() {
        Some(CastUdfInfo {
            is_try: f.is_try(),
            null_on_error: f.null_on_error(),
        })
    } else if let Some(f) = func.downcast_ref::<TimeToNumeric>() {
        Some(CastUdfInfo {
            is_try: f.is_try(),
            null_on_error: f.null_on_error(),
        })
    } else if let Some(f) = func.downcast_ref::<Date>() {
        let is_try = f.is_try() || f.null_on_overflow();
        Some(CastUdfInfo {
            is_try,
            null_on_error: f.null_on_error() || f.null_on_overflow(),
        })
    } else if let Some(f) = func.downcast_ref::<ConvertTz>() {
        match f.mode() {
            ConvertTzMode::Cast => Some(CastUdfInfo {
                is_try: false,
                null_on_error: false,
            }),
            ConvertTzMode::TryCast => Some(CastUdfInfo {
                is_try: true,
                null_on_error: true,
            }),
            ConvertTzMode::Function => None,
        }
    } else if let Some(f) = func.downcast_ref::<Time>() {
        f.is_cast().then(|| CastUdfInfo {
            is_try: f.is_try(),
            null_on_error: f.null_on_error(),
        })
    } else if let Some(f) = func.downcast_ref::<ContainerTemporalCast>() {
        Some(CastUdfInfo {
            is_try: f.is_try(),
            null_on_error: f.null_on_error(),
        })
    } else if let Some(f) = func.downcast_ref::<YearMonthInterval>() {
        Some(CastUdfInfo {
            is_try: f.safe(),
            null_on_error: f.safe(),
        })
    } else if let Some(f) = func.downcast_ref::<DayTimeInterval>() {
        Some(CastUdfInfo {
            is_try: f.safe(),
            null_on_error: f.safe(),
        })
    } else {
        func.downcast_ref::<CalendarInterval>()
            .map(|f| CastUdfInfo {
                is_try: f.safe(),
                null_on_error: f.safe(),
            })
    }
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
        (DataType::Date32 | DataType::Date64, DataType::Timestamp(_, _))
        | (DataType::Timestamp(_, _), DataType::Date32 | DataType::Date64)
        | (DataType::Date64, DataType::Date32)
        | (
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _),
            DataType::Time32(_) | DataType::Time64(_),
        )
        | (
            DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Duration(_)
            | DataType::Interval(_),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        )
        | (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Interval(_)
            | DataType::Duration(_),
        )
        | (DataType::Boolean, DataType::Timestamp(_, Some(_)))
        | (
            DataType::Timestamp(_, Some(_)) | DataType::Date32 | DataType::Date64,
            DataType::Boolean,
        ) => true,
        _ => false,
    }
}

fn field_is_session_timezone_sensitive_cast(src: &Field, tgt: &Field) -> bool {
    if matches!(
        (field_time_precision(src), field_time_precision(tgt)),
        (Some(sp), Some(tp)) if sp > tp
    ) {
        return true;
    }
    is_session_timezone_sensitive_cast(src.data_type(), tgt.data_type())
}

/// Returns `true` when casting `source` to `target` involves at least one leaf or container
/// temporal conversion requiring Spark session-timezone-aware Sail cast lowering.
pub fn is_session_timezone_sensitive_cast(source: &DataType, target: &DataType) -> bool {
    if source == target || matches!(source, DataType::Null) {
        return false;
    }
    if let DataType::Dictionary(_, inner_src) = source {
        return is_session_timezone_sensitive_cast(inner_src, target);
    }
    if let DataType::Dictionary(_, inner_tgt) = target {
        return is_session_timezone_sensitive_cast(source, inner_tgt);
    }
    if let (DataType::RunEndEncoded(_, inner_src), DataType::RunEndEncoded(_, inner_tgt)) =
        (source, target)
    {
        return field_is_session_timezone_sensitive_cast(inner_src, inner_tgt);
    }
    if let DataType::RunEndEncoded(_, inner_src) = source {
        let tgt = Field::new("", target.clone(), true);
        return field_is_session_timezone_sensitive_cast(inner_src, &tgt);
    }
    if let DataType::RunEndEncoded(_, inner_tgt) = target {
        let src = Field::new("", source.clone(), true);
        return field_is_session_timezone_sensitive_cast(&src, inner_tgt);
    }

    match (source, target) {
        (DataType::Struct(sf), DataType::Struct(tf)) if sf.len() == tf.len() => {
            match match_reordered_struct_fields(sf, tf) {
                Some(reorder) => tf.iter().enumerate().any(|(tgt_i, t)| {
                    reorder
                        .get(tgt_i)
                        .and_then(|&src_i| sf.get(src_i))
                        .is_some_and(|s| field_is_session_timezone_sensitive_cast(s, t))
                }),
                None => sf
                    .iter()
                    .zip(tf.iter())
                    .any(|(s, t)| field_is_session_timezone_sensitive_cast(s, t)),
            }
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
        ) => field_is_session_timezone_sensitive_cast(s, t),
        (DataType::Map(se, _), DataType::Map(te, _)) => match (se.data_type(), te.data_type()) {
            // Map entries are always positional (key at 0, value at 1), never matched by name.
            (DataType::Struct(sf), DataType::Struct(tf)) if sf.len() == tf.len() => sf
                .iter()
                .zip(tf.iter())
                .any(|(s, t)| field_is_session_timezone_sensitive_cast(s, t)),
            _ => field_is_session_timezone_sensitive_cast(se, te),
        },
        (DataType::Union(sf, sm), DataType::Union(tf, tm)) if sm == tm && sf.len() == tf.len() => {
            sf.iter()
                .zip(tf.iter())
                .any(|((_, s), (_, t))| field_is_session_timezone_sensitive_cast(s, t))
        }
        (_, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
            if is_structural_container(source) =>
        {
            contains_temporal_or_interval_type(source)
        }
        _ if !is_structural_container(source) && !is_structural_container(target) => {
            leaf_cast_requires_sail_temporal(source, target)
        }
        _ => false,
    }
}

fn rescale_timestamp_expr_inner(
    expr: Expr,
    source_unit: TimeUnit,
    target_unit: TimeUnit,
    target_is_ltz: bool,
    is_try: bool,
) -> Expr {
    if source_unit == target_unit {
        return expr;
    }
    if unit_rank(source_unit) > unit_rank(target_unit) {
        ScalarUDF::from(TimestampUnitDownscale::new(target_unit, target_is_ltz)).call(vec![expr])
    } else {
        let target_dt = DataType::Timestamp(target_unit, target_is_ltz.then(|| Arc::from("UTC")));
        if is_try {
            Expr::TryCast(TryCast::new(Box::new(expr), target_dt))
        } else {
            cast(expr, target_dt)
        }
    }
}

fn cast_timestamp_tz_and_unit_inner(
    expr: Expr,
    from_unit: TimeUnit,
    to_unit: TimeUnit,
    target_is_ltz: bool,
    session_tz: &str,
    is_try: bool,
) -> Expr {
    let shift_tz = |input: Expr| {
        if target_is_ltz {
            let tz: Arc<str> = Arc::from(session_tz);
            cast_timestamp_ntz_to_ltz(input, &tz, is_try)
        } else {
            cast_timestamp_ltz_to_ntz(input, session_tz, is_try)
        }
    };
    if unit_rank(from_unit) > unit_rank(to_unit) {
        // Downscale before shifting when narrowing precision so integer-second timezone shifts
        // cannot spuriously overflow fine-grained `Nanosecond` ticks.
        let downscaled =
            ScalarUDF::from(TimestampUnitDownscale::new(to_unit, !target_is_ltz)).call(vec![expr]);
        shift_tz(downscaled)
    } else {
        rescale_timestamp_expr_inner(shift_tz(expr), from_unit, to_unit, target_is_ltz, is_try)
    }
}

/// Converts a timestamp expression across `TIMESTAMP_NTZ <-> TIMESTAMP_LTZ` in `session_tz`
/// and/or rescales across `TimeUnit`s.
pub fn cast_timestamp_tz_and_unit(
    expr: Expr,
    source_type: &DataType,
    target_type: &DataType,
    session_tz: &str,
) -> Expr {
    let source_leaf = unwrap_dictionary_and_ree(source_type);
    let target_leaf = unwrap_dictionary_and_ree(target_type);
    let (DataType::Timestamp(from_unit, from_tz), DataType::Timestamp(to_unit, to_tz)) =
        (source_leaf, target_leaf)
    else {
        return cast(expr, target_type.clone());
    };
    let converted = match (from_tz.is_some(), to_tz.is_some()) {
        (false, true) => {
            cast_timestamp_tz_and_unit_inner(expr, *from_unit, *to_unit, true, session_tz, false)
        }
        (true, false) => {
            cast_timestamp_tz_and_unit_inner(expr, *from_unit, *to_unit, false, session_tz, false)
        }
        (true, true) => {
            if from_unit == to_unit {
                let canonical = DataType::Timestamp(*to_unit, Some(Arc::from("UTC")));
                if source_type == &canonical {
                    expr
                } else {
                    cast(expr, canonical)
                }
            } else {
                rescale_timestamp_expr_inner(expr, *from_unit, *to_unit, true, false)
            }
        }
        (false, false) => {
            if from_unit == to_unit {
                if source_type == target_type {
                    expr
                } else {
                    cast(expr, target_type.clone())
                }
            } else {
                rescale_timestamp_expr_inner(expr, *from_unit, *to_unit, false, false)
            }
        }
    };
    if target_type != target_leaf {
        cast(converted, target_type.clone())
    } else {
        converted
    }
}

/// Returns `true` when casting `source` to `target` (after peeling outer
/// `Dictionary`/`RunEndEncoded` wrappers on `source` when `target` is not encoded, matching
/// `widen_encoded_cast_nullability`) would route into DataFusion 56's
/// `nested_struct::cast_column` with a nested `Dictionary` or `RunEndEncoded` wrapper targeting
/// `DataType::Struct`, which `cast_column` rejects.
pub fn requires_encoded_struct_container_cast(source: &DataType, target: &DataType) -> bool {
    let effective_source = if matches!(
        target,
        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
    ) {
        source
    } else {
        unwrap_dictionary_and_ree(source)
    };
    requires_nested_struct_cast(effective_source, target)
        && has_encoded_to_struct_pair(effective_source, target)
}

fn has_encoded_to_struct_pair(source: &DataType, target: &DataType) -> bool {
    match (source, target) {
        (DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _), DataType::Struct(tf)) => {
            matches!(unwrap_dictionary_and_ree(source), DataType::Struct(sf) if sf.len() == tf.len())
        }
        (DataType::Struct(sf), DataType::Struct(tf)) if sf.len() == tf.len() => {
            if let Some(reorder) = match_reordered_struct_fields(sf, tf) {
                tf.iter().enumerate().any(|(tgt_i, t)| {
                    reorder
                        .get(tgt_i)
                        .and_then(|&src_i| sf.get(src_i))
                        .is_some_and(|s| has_encoded_to_struct_pair(s.data_type(), t.data_type()))
                })
            } else {
                sf.iter()
                    .zip(tf.iter())
                    .any(|(s, t)| has_encoded_to_struct_pair(s.data_type(), t.data_type()))
            }
        }
        (DataType::List(s), DataType::List(t))
        | (DataType::LargeList(s), DataType::LargeList(t))
        | (DataType::ListView(s), DataType::ListView(t))
        | (DataType::LargeListView(s), DataType::LargeListView(t))
        | (DataType::FixedSizeList(s, _), DataType::FixedSizeList(t, _)) => {
            has_encoded_to_struct_pair(s.data_type(), t.data_type())
        }
        (DataType::Map(se, _), DataType::Map(te, _)) => match (se.data_type(), te.data_type()) {
            (DataType::Struct(sf), DataType::Struct(tf)) if sf.len() == tf.len() => sf
                .iter()
                .zip(tf.iter())
                .any(|(s, t)| has_encoded_to_struct_pair(s.data_type(), t.data_type())),
            _ => has_encoded_to_struct_pair(se.data_type(), te.data_type()),
        },
        (DataType::Dictionary(_, sv), DataType::Dictionary(_, tv)) => {
            has_encoded_to_struct_pair(sv, tv)
        }
        (DataType::Union(sf, sm), DataType::Union(tf, tm)) if sm == tm && sf.len() == tf.len() => {
            sf.iter().zip(tf.iter()).any(|((sl, s), (tl, t))| {
                sl == tl && has_encoded_to_struct_pair(s.data_type(), t.data_type())
            })
        }
        _ => false,
    }
}

fn lower_temporal_cast_transformed(
    expr: Expr,
    source_field: &Field,
    target_field: &Field,
    is_try: bool,
    session_tz: &str,
    ansi_mode: bool,
    schema: &DFSchema,
) -> Result<Transformed<Expr>> {
    let source_type = source_field.data_type();
    let target_type = target_field.data_type();
    if requires_encoded_struct_container_cast(source_type, target_type) {
        let field_ref: FieldRef = Arc::new(target_field.clone());
        let normalized = normalize_field_timestamps_to_utc(&field_ref);
        let udf =
            ContainerTemporalCast::new(normalized, Some(Arc::from(session_tz)), ansi_mode, is_try);
        return Ok(Transformed::yes(ScalarUDF::from(udf).call(vec![expr])));
    }
    if !contains_temporal_or_interval_type(source_type)
        && !contains_temporal_or_interval_type(target_type)
    {
        return Ok(Transformed::no(expr));
    }

    let source_leaf = unwrap_dictionary_and_ree(source_type);
    if matches!(source_leaf, DataType::Null) {
        return Ok(Transformed::no(expr));
    }
    let session_tz_arc: Arc<str> = Arc::from(session_tz);

    // 1. Temporal/interval (or container containing temporal/interval) -> String
    if matches!(
        target_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) && contains_temporal_or_interval_type(source_leaf)
    {
        let tz = Some(session_tz_arc);
        let udf = match target_type {
            DataType::LargeUtf8 => ScalarUDF::from(ToLargeUtf8::new().with_timezone(tz)),
            DataType::Utf8View => ScalarUDF::from(ToUtf8View::new().with_timezone(tz)),
            _ => ScalarUDF::from(ToUtf8::new().with_timezone(tz)),
        };
        return Ok(Transformed::yes(udf.call(vec![expr])));
    }

    // 2. Structural container or encoded target casts
    if is_structural_container(source_type) || is_any_container_or_encoded(target_type) {
        if field_is_session_timezone_sensitive_cast(source_field, target_field) {
            let field_ref: FieldRef = Arc::new(target_field.clone());
            let normalized = normalize_field_timestamps_to_utc(&field_ref);
            let udf =
                ContainerTemporalCast::new(normalized, Some(session_tz_arc), ansi_mode, is_try);
            return Ok(Transformed::yes(ScalarUDF::from(udf).call(vec![expr])));
        }
        return Ok(Transformed::no(expr));
    }

    // Never lower internal raw physical tick casts (`Numeric <-> Timestamp`, `Numeric <-> Time`,
    // `Time -> Timestamp`); explicit SQL casts handle those at plan resolution.
    if (source_leaf.is_numeric()
        && matches!(
            target_type,
            DataType::Timestamp(_, _) | DataType::Time32(_) | DataType::Time64(_)
        ))
        || (matches!(
            source_leaf,
            DataType::Timestamp(_, _) | DataType::Time32(_) | DataType::Time64(_)
        ) && target_type.is_numeric())
        || (matches!(source_leaf, DataType::Time32(_) | DataType::Time64(_))
            && matches!(target_type, DataType::Timestamp(_, _)))
    {
        return Ok(Transformed::no(expr));
    }

    // 3. Timestamp <-> Timestamp
    if let (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2)) = (source_leaf, target_type)
    {
        return match (tz1.is_some(), tz2.is_some()) {
            (true, true) => {
                if u1 == u2 {
                    let canonical = DataType::Timestamp(*u2, Some(Arc::from("UTC")));
                    if source_type == &canonical {
                        Ok(Transformed::yes(expr))
                    } else {
                        Ok(Transformed::no(expr))
                    }
                } else if unit_rank(*u1) > unit_rank(*u2) {
                    Ok(Transformed::yes(
                        ScalarUDF::from(TimestampUnitDownscale::new(*u2, true)).call(vec![expr]),
                    ))
                } else {
                    Ok(Transformed::no(expr))
                }
            }
            (false, false) => {
                if u1 == u2 && source_type == target_type {
                    Ok(Transformed::yes(expr))
                } else if unit_rank(*u1) > unit_rank(*u2) {
                    Ok(Transformed::yes(
                        ScalarUDF::from(TimestampUnitDownscale::new(*u2, false)).call(vec![expr]),
                    ))
                } else {
                    Ok(Transformed::no(expr))
                }
            }
            (false, true) => Ok(Transformed::yes(cast_timestamp_tz_and_unit_inner(
                expr, *u1, *u2, true, session_tz, is_try,
            ))),
            (true, false) => Ok(Transformed::yes(cast_timestamp_tz_and_unit_inner(
                expr, *u1, *u2, false, session_tz, is_try,
            ))),
        };
    }

    // 4. Date32 / Date64 -> Timestamp
    if let (DataType::Date32 | DataType::Date64, DataType::Timestamp(u, tz_opt)) =
        (source_leaf, target_type)
    {
        let udf = Timestamp::try_new(Some(session_tz_arc), ansi_mode, is_try)?
            .with_is_ltz(tz_opt.is_some())
            .with_target_unit(*u)
            .with_null_on_overflow(is_try);
        return Ok(Transformed::yes(ScalarUDF::from(udf).call(vec![expr])));
    }

    // 5. Timestamp | Date64 | String -> Date32 / Date64
    if matches!(target_type, DataType::Date32 | DataType::Date64)
        && (matches!(source_leaf, DataType::Timestamp(_, _))
            || (matches!(source_leaf, DataType::Date64) && *target_type == DataType::Date32)
            || source_leaf.is_string())
    {
        let date_expr = ScalarUDF::from(Date::from_parts(
            is_try,
            Some(session_tz_arc),
            ansi_mode,
            false,
            is_try,
        ))
        .call(vec![expr]);
        let out = if *target_type == DataType::Date64 {
            cast(date_expr, DataType::Date64)
        } else {
            date_expr
        };
        return Ok(Transformed::yes(out));
    }

    // 6. String | Time | Timestamp -> Time32 / Time64
    if matches!(target_type, DataType::Time32(_) | DataType::Time64(_))
        && (source_leaf.is_string()
            || matches!(
                source_leaf,
                DataType::Time32(_) | DataType::Time64(_) | DataType::Timestamp(_, _)
            ))
    {
        if !matches!(expr, Expr::Case(_))
            && source_type == target_type
            && field_time_precision_metadata_raw(source_field)
                == field_time_precision_metadata_raw(target_field)
        {
            return Ok(Transformed::yes(expr));
        }
        let precision = field_time_precision(target_field).unwrap_or(6);
        let converted = ScalarUDF::from(Time::new_cast(
            ansi_mode,
            Some(session_tz_arc),
            precision,
            is_try,
        ))
        .call(vec![expr]);
        if time_data_type_for_precision(precision) != *target_type {
            let conv_nullable = converted.nullable(schema)?;
            let out_field = Arc::new(field_with_time_precision(
                Field::new("cast", target_type.clone(), conv_nullable),
                precision,
            ));
            return Ok(Transformed::yes(Expr::Cast(Cast::new_from_field(
                Box::new(converted),
                out_field,
            ))));
        }
        return Ok(Transformed::yes(converted));
    }

    // 7. String -> Timestamp
    if source_leaf.is_string()
        && let DataType::Timestamp(u, tz_opt) = target_type
    {
        let udf = Timestamp::try_new(Some(session_tz_arc), ansi_mode, is_try)?
            .with_is_ltz(tz_opt.is_some())
            .with_target_unit(*u)
            .with_null_on_overflow(is_try);
        return Ok(Transformed::yes(ScalarUDF::from(udf).call(vec![expr])));
    }

    // 8. String -> Interval / Duration
    if source_leaf.is_string() {
        let qualifier = field_spark_interval_metadata(target_field)?;
        match target_type {
            DataType::Interval(IntervalUnit::YearMonth) => {
                return Ok(Transformed::yes(
                    ScalarUDF::from(YearMonthInterval::new(qualifier, is_try)).call(vec![expr]),
                ));
            }
            DataType::Duration(TimeUnit::Microsecond) => {
                return Ok(Transformed::yes(
                    ScalarUDF::from(DayTimeInterval::new(qualifier, is_try)).call(vec![expr]),
                ));
            }
            DataType::Interval(IntervalUnit::MonthDayNano) => {
                return Ok(Transformed::yes(
                    ScalarUDF::from(CalendarInterval::new(qualifier, is_try || !ansi_mode))
                        .call(vec![expr]),
                ));
            }
            _ => {}
        }
    }

    // 9. Non-ANSI Boolean <-> Timestamp(LTZ) and Date -> Boolean
    if !ansi_mode
        && !is_try
        && matches!(
            (source_leaf, target_type),
            (DataType::Boolean, DataType::Timestamp(_, Some(_)))
                | (
                    DataType::Timestamp(_, Some(_)) | DataType::Date32 | DataType::Date64,
                    DataType::Boolean
                )
        )
    {
        return match lower_legacy_boolean_temporal_cast(expr, source_type, target_type)? {
            Some(lowered) => Ok(Transformed::yes(lowered)),
            None => internal_err!(
                "expected legacy boolean temporal cast lowering for {source_type} -> {target_type}"
            ),
        };
    }

    Ok(Transformed::no(expr))
}

/// Returns the tick multiplier/divisor for a `Duration` field's Spark `DayTimeIntervalType`
/// `endField`, matching Spark `IntervalUtils.scala:921-937` (`DAY` -> `86_400`, `HOUR` ->
/// `3_600`, `MINUTE` -> `60`, `SECOND` / unqualified -> `1`, scaled by the Arrow `TimeUnit`).
pub fn day_time_end_field_multiplier(field: &Field) -> i64 {
    let base = match unwrap_dictionary_and_ree(field.data_type()) {
        DataType::Duration(unit) => ticks_per_second(*unit),
        _ => 1_000_000,
    };
    match field_spark_interval_metadata(field).ok().flatten() {
        Some(SparkIntervalMetadata::DayTime { end_field, .. }) => match end_field {
            DayTimeIntervalField::Day => base * 86_400,
            DayTimeIntervalField::Hour => base * 3_600,
            DayTimeIntervalField::Minute => base * 60,
            DayTimeIntervalField::Second => base,
        },
        _ => base,
    }
}

/// Lowers legacy (non-ANSI, non-`TRY_CAST`) `Boolean <-> Timestamp(LTZ)` and `Date -> Boolean`
/// casts shared between `sail-plan` (`cast.rs`) and `lower_cast.rs`.
pub fn lower_legacy_boolean_temporal_cast(
    expr: Expr,
    from: &DataType,
    to: &DataType,
) -> Result<Option<Expr>> {
    let source_leaf = unwrap_dictionary_and_ree(from);
    let target_leaf = unwrap_dictionary_and_ree(to);
    let converted = match (source_leaf, target_leaf) {
        (DataType::Boolean, DataType::Timestamp(to_unit, Some(_))) => {
            let unpacked = if source_leaf == from {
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
            match to_unit {
                TimeUnit::Microsecond => micros,
                TimeUnit::Nanosecond => cast(
                    micros,
                    DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
                ),
                TimeUnit::Second | TimeUnit::Millisecond => {
                    ScalarUDF::from(TimestampUnitDownscale::new(*to_unit, true)).call(vec![micros])
                }
            }
        }
        (DataType::Timestamp(_, Some(_)), DataType::Boolean) => {
            let unpacked = if source_leaf == from {
                expr
            } else {
                cast(expr, source_leaf.clone())
            };
            cast(unpacked, DataType::Int64).not_eq(lit(0_i64))
        }
        (DataType::Date32 | DataType::Date64, DataType::Boolean) => {
            // Per `Cast.scala:856-857`, casting `DATE` to `BOOLEAN` returns `Boolean` `NULL`.
            let null_bool = lit(ScalarValue::Boolean(None));
            when(expr.is_null(), null_bool.clone()).otherwise(null_bool)?
        }
        _ => return Ok(None),
    };
    Ok(Some(if target_leaf == to {
        converted
    } else {
        cast(converted, to.clone())
    }))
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

fn literal_timestamp_ltz_ticks(expr: &Expr, unit: TimeUnit) -> Option<i64> {
    let sv = match expr {
        Expr::Literal(v, _) => v,
        Expr::Cast(Cast { expr: inner, field }) => match inner.as_ref() {
            Expr::Literal(v, _)
                if matches!(
                    (v.data_type(), field.data_type()),
                    (DataType::Timestamp(u1, Some(_)), DataType::Timestamp(u2, Some(_)))
                        if u1 == *u2
                ) =>
            {
                v
            }
            _ => return None,
        },
        _ => return None,
    };
    match (sv, unit) {
        (ScalarValue::TimestampSecond(Some(v), Some(_)), TimeUnit::Second)
        | (ScalarValue::TimestampMillisecond(Some(v), Some(_)), TimeUnit::Millisecond)
        | (ScalarValue::TimestampMicrosecond(Some(v), Some(_)), TimeUnit::Microsecond)
        | (ScalarValue::TimestampNanosecond(Some(v), Some(_)), TimeUnit::Nanosecond) => Some(*v),
        _ => None,
    }
}

fn literal_date_days(expr: &Expr, target_dt: &DataType) -> Option<i32> {
    let Expr::Literal(sv, _) = expr else {
        return None;
    };
    match (sv, target_dt) {
        (ScalarValue::Date32(Some(days)), DataType::Date32) => Some(*days),
        (ScalarValue::Date64(Some(ms)), DataType::Date64) if ms.rem_euclid(MILLIS_PER_DAY) == 0 => {
            i32::try_from(ms.div_euclid(MILLIS_PER_DAY)).ok()
        }
        _ => None,
    }
}

fn unwrap_ntz_to_ltz_literal(
    cast_expr: &Expr,
    constant: &Expr,
    spark_tz: SparkTimeZone,
    schema: &DFSchema,
) -> Option<(Expr, Expr)> {
    let (value, target_unit, tz): (&Expr, TimeUnit, SparkTimeZone) = match cast_expr {
        Expr::Cast(Cast { expr, field }) => {
            let DataType::Timestamp(unit, Some(_)) = field.data_type() else {
                return None;
            };
            (expr.as_ref(), *unit, spark_tz)
        }
        Expr::ScalarFunction(ScalarFunction { func, args }) => {
            let conv = func.inner().downcast_ref::<ConvertTz>()?;
            if conv.mode() != ConvertTzMode::Cast || !conv.output_ltz() {
                return None;
            }
            let [arg] = args.as_slice() else {
                return None;
            };
            let DataType::Timestamp(unit, None) =
                *unwrap_dictionary_and_ree(&arg.get_type(schema).ok()?)
            else {
                return None;
            };
            let tz = match conv.fixed_source_tz() {
                Some(raw) => SparkTimeZone::parse(raw).ok()?,
                None => spark_tz,
            };
            (arg, unit, tz)
        }
        _ => return None,
    };
    if matches!(value, Expr::Literal(..)) || value.is_volatile() {
        return None;
    }
    let raw_val_dt = value.get_type(schema).ok()?;
    let DataType::Timestamp(value_unit, None) = *unwrap_dictionary_and_ree(&raw_val_dt) else {
        return None;
    };
    let u_ticks = literal_timestamp_ltz_ticks(constant, target_unit)?;
    let w_ticks = bijective_monotone_local_ticks(&tz, u_ticks, target_unit)?;
    let rescaled = if value_unit != target_unit {
        rescale_timestamp_expr_inner(value.clone(), value_unit, target_unit, false, false)
    } else if matches!(raw_val_dt, DataType::Timestamp(_, None)) {
        value.clone()
    } else {
        cast(value.clone(), DataType::Timestamp(target_unit, None))
    };
    Some((
        rescaled,
        lit(make_timestamp_scalar(w_ticks, target_unit, None)),
    ))
}

fn unwrap_date_cast_literal(
    cast_expr: &Expr,
    op: Operator,
    constant: &Expr,
    spark_tz: SparkTimeZone,
    schema: &DFSchema,
) -> Option<Expr> {
    let (value, target_dt, tz): (&Expr, DataType, SparkTimeZone) = match cast_expr {
        Expr::Cast(Cast { expr, field }) => {
            let dt = field.data_type();
            if !matches!(dt, DataType::Date32 | DataType::Date64) {
                return None;
            }
            (expr.as_ref(), dt.clone(), spark_tz)
        }
        Expr::ScalarFunction(ScalarFunction { func, args }) => {
            let date = func.inner().downcast_ref::<Date>()?;
            if date.is_try() || date.null_on_overflow() {
                return None;
            }
            let [arg] = args.as_slice() else {
                return None;
            };
            let tz = match date.timezone() {
                Some(raw) => SparkTimeZone::parse(raw).ok()?,
                None => spark_tz,
            };
            (arg, DataType::Date32, tz)
        }
        _ => return None,
    };
    if matches!(value, Expr::Literal(..)) || value.is_volatile() {
        return None;
    }
    let raw_val_dt = value.get_type(schema).ok()?;
    let DataType::Timestamp(unit, Some(ref col_tz)) = *unwrap_dictionary_and_ree(&raw_val_dt)
    else {
        return None;
    };
    if !matches!(unit, TimeUnit::Microsecond | TimeUnit::Nanosecond) {
        return None;
    }
    let days = literal_date_days(constant, &target_dt)?;
    let (lower, upper) = date_utc_bounds_ticks(&tz, days, unit)?;
    let val_expr = if matches!(raw_val_dt, DataType::Timestamp(_, Some(_))) {
        value.clone()
    } else {
        cast(
            value.clone(),
            DataType::Timestamp(unit, Some(Arc::clone(col_tz))),
        )
    };
    let start = lit(make_timestamp_scalar(lower, unit, Some(Arc::clone(col_tz))));
    let end = lit(make_timestamp_scalar(upper, unit, Some(Arc::clone(col_tz))));
    Some(match op {
        Operator::Eq => val_expr.clone().gt_eq(start).and(val_expr.lt(end)),
        Operator::NotEq => val_expr.clone().lt(start).or(val_expr.gt_eq(end)),
        Operator::Lt => val_expr.lt(start),
        Operator::LtEq => val_expr.lt(end),
        Operator::Gt => val_expr.gt_eq(end),
        Operator::GtEq => val_expr.gt_eq(start),
        Operator::IsNotDistinctFrom => val_expr
            .clone()
            .is_not_null()
            .and(val_expr.clone().gt_eq(start))
            .and(val_expr.lt(end)),
        Operator::IsDistinctFrom => val_expr
            .clone()
            .lt(start)
            .or(val_expr.clone().gt_eq(end))
            .or(val_expr.is_null()),
        _ => return None,
    })
}

fn rewrite_single_node(
    node: Expr,
    schema: &DFSchema,
    session_tz: &str,
    spark_tz: SparkTimeZone,
    ansi_mode: bool,
) -> Result<Transformed<Expr>> {
    match node {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if is_comparison(op) => {
            if let Some(unwrapped) = unwrap_date_cast_literal(&left, op, &right, spark_tz, schema)
                .or_else(|| {
                    op.swap()
                        .and_then(|s| unwrap_date_cast_literal(&right, s, &left, spark_tz, schema))
                })
            {
                Ok(Transformed::yes(unwrapped))
            } else if let Some((value, wall)) =
                unwrap_ntz_to_ltz_literal(&left, &right, spark_tz, schema)
            {
                Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(value),
                    op,
                    Box::new(wall),
                ))))
            } else if let Some((value, wall)) =
                unwrap_ntz_to_ltz_literal(&right, &left, spark_tz, schema)
            {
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
        Expr::Cast(Cast { expr: value, field }) => {
            lower_cast_node(*value, field, false, session_tz, ansi_mode, schema)
        }
        Expr::TryCast(TryCast { expr: value, field }) => {
            lower_cast_node(*value, field, true, session_tz, ansi_mode, schema)
        }
        other => Ok(Transformed::no(other)),
    }
}

/// Rewrites a single logical expression node (without recursing into children) for bottom-up
/// optimizer passes such as `TypeCoercionRewriter::f_up`.
pub fn rewrite_session_timestamp_node(
    expr: Expr,
    schema: &DFSchema,
    config: &ConfigOptions,
) -> Result<Transformed<Expr>> {
    if !matches!(expr, Expr::BinaryExpr(_) | Expr::Cast(_) | Expr::TryCast(_)) {
        return Ok(Transformed::no(expr));
    }
    let (session_tz, spark_tz, ansi_mode) = SparkSessionTimeZone::resolve(config)?;
    rewrite_single_node(expr, schema, session_tz, spark_tz, ansi_mode)
}

/// Rewrites a single logical expression's temporal casts and bijective-monotone literal
/// comparisons using `config`'s Spark session time zone and ANSI mode. Complex constant
/// expressions and `IN`-list range rewrites are delegated to DataFusion's `ExprSimplifier`
/// via `ScalarUDFImpl::preimage` on `Date`, `ConvertTz`, `Timestamp`, and
/// `TimestampUnitDownscale`.
pub fn rewrite_session_timestamp_expr_transformed(
    expr: Expr,
    schema: &DFSchema,
    config: &ConfigOptions,
) -> Result<Transformed<Expr>> {
    let (session_tz, spark_tz, ansi_mode) = SparkSessionTimeZone::resolve(config)?;
    expr.transform_down(|node| rewrite_single_node(node, schema, session_tz, spark_tz, ansi_mode))
}

fn is_always_null_expr(expr: &Expr, schema: &DFSchema) -> bool {
    match expr {
        Expr::Literal(v, _) => v.is_null(),
        Expr::Alias(alias) => is_always_null_expr(&alias.expr, schema),
        Expr::Cast(Cast { expr: inner, .. }) | Expr::TryCast(TryCast { expr: inner, .. }) => {
            is_always_null_expr(inner, schema)
        }
        Expr::Case(case) => {
            case.when_then_expr
                .iter()
                .all(|(_, then_expr)| is_always_null_expr(then_expr, schema))
                && case
                    .else_expr
                    .as_deref()
                    .is_none_or(|else_expr| is_always_null_expr(else_expr, schema))
        }
        _ => expr
            .to_field(schema)
            .ok()
            .is_some_and(|(_, f)| unwrap_dictionary_and_ree(f.data_type()).is_null()),
    }
}

fn time_unit_of(dt: &DataType) -> Option<TimeUnit> {
    match unwrap_dictionary_and_ree(dt) {
        DataType::Time32(unit) | DataType::Time64(unit) => Some(*unit),
        _ => None,
    }
}

fn effective_time_precision(expr: &Expr, source_field: &Field, schema: &DFSchema) -> Option<u8> {
    if is_always_null_expr(expr, schema) {
        return field_time_precision(source_field).map(|_| 0);
    }
    match expr {
        Expr::Alias(alias) => {
            if let Some(meta) = &alias.metadata
                && meta.inner().contains_key(SAIL_TIME_PRECISION_METADATA_KEY)
            {
                return field_time_precision(source_field);
            }
            let (_, inner_field) = alias.expr.to_field(schema).ok()?;
            effective_time_precision(&alias.expr, inner_field.as_ref(), schema)
        }
        Expr::Cast(Cast { expr: inner, .. }) | Expr::TryCast(TryCast { expr: inner, .. }) => {
            let cast_p = field_time_precision(source_field)?;
            if let Ok((_, inner_field)) = inner.to_field(schema)
                && let (Some(inner_u), Some(cast_u)) = (
                    time_unit_of(inner_field.data_type()),
                    time_unit_of(source_field.data_type()),
                )
                && unit_rank(inner_u) < unit_rank(cast_u)
                && let Some(inner_p) = effective_time_precision(inner, inner_field.as_ref(), schema)
            {
                return Some(inner_p.min(cast_p));
            }
            Some(cast_p)
        }
        Expr::Case(case) => {
            let mut max_p: Option<u8> = None;
            for (_, then_expr) in &case.when_then_expr {
                if is_always_null_expr(then_expr, schema) {
                    continue;
                }
                let (_, branch_field) = then_expr.to_field(schema).ok()?;
                let p = effective_time_precision(then_expr, branch_field.as_ref(), schema)?;
                max_p = Some(max_p.map_or(p, |cur| cur.max(p)));
            }
            if let Some(else_expr) = &case.else_expr
                && !is_always_null_expr(else_expr, schema)
            {
                let (_, branch_field) = else_expr.to_field(schema).ok()?;
                let p = effective_time_precision(else_expr, branch_field.as_ref(), schema)?;
                max_p = Some(max_p.map_or(p, |cur| cur.max(p)));
            }
            max_p
        }
        _ => field_time_precision(source_field),
    }
}

fn lower_cast_node(
    value: Expr,
    field: FieldRef,
    is_try: bool,
    session_tz: &str,
    ansi_mode: bool,
    schema: &DFSchema,
) -> Result<Transformed<Expr>> {
    let restore = |value: Expr, field: FieldRef| {
        if is_try {
            Expr::TryCast(TryCast::new_from_field(Box::new(value), field))
        } else {
            Expr::Cast(Cast::new_from_field(Box::new(value), field))
        }
    };
    let (_, source_field) = value.to_field(schema)?;
    let raw_source_type = source_field.data_type();
    let plain_time = matches!(raw_source_type, DataType::Time32(_) | DataType::Time64(_))
        && matches!(field.data_type(), DataType::Time32(_) | DataType::Time64(_));
    if !is_try
        && plain_time
        && let (Some(src_p), Some(tgt_p)) = (
            effective_time_precision(&value, source_field.as_ref(), schema),
            field_time_precision(field.as_ref()),
        )
        && src_p <= tgt_p
    {
        let src_meta = field_time_precision_metadata_raw(source_field.as_ref());
        let tgt_meta = field_time_precision_metadata_raw(field.as_ref());
        if raw_source_type == field.data_type() && src_meta == tgt_meta {
            return Ok(Transformed::yes(value));
        }
        // Preserve explicit `sail:time_precision` metadata on widening / metadata-only `TIME`
        // casts without lowering to `Time::new_cast`. Align target nullability with
        // `source_field` so logical `Expr::Cast` and physical `CastExpr` agree.
        let out_nullable = source_field.is_nullable();
        let needs_explicit_name = field.name().is_empty() && src_meta != tgt_meta;
        if field.is_nullable() != out_nullable || needs_explicit_name {
            let mut aligned = field.as_ref().clone().with_nullable(out_nullable);
            if needs_explicit_name {
                aligned = aligned.with_name("cast");
            }
            return Ok(Transformed::yes(restore(value, Arc::new(aligned))));
        }
        return Ok(Transformed::no(restore(value, field)));
    }
    let lowered = lower_temporal_cast_transformed(
        value,
        source_field.as_ref(),
        field.as_ref(),
        is_try,
        session_tz,
        ansi_mode,
        schema,
    )?;
    if lowered.transformed {
        return Ok(lowered);
    }
    let normalized_field = normalize_field_timestamps_to_utc(&field);
    if normalized_field != field {
        return Ok(Transformed::yes(restore(lowered.data, normalized_field)));
    }
    Ok(Transformed::no(restore(lowered.data, field)))
}

/// Rewrites a single logical expression's temporal casts and bijective-monotone literal
/// comparisons using `config`'s Spark session time zone and ANSI mode.
pub fn rewrite_session_timestamp_expr(
    expr: Expr,
    schema: &DFSchema,
    config: &ConfigOptions,
) -> Result<Expr> {
    rewrite_session_timestamp_expr_transformed(expr, schema, config).map(|t| t.data)
}
