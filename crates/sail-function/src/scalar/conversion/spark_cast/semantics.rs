// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, Fields, IntervalUnit, TimeUnit};
use datafusion::catalog::Session;
use datafusion::physical_expr::PhysicalExpr;
use datafusion_common::{Column, DFSchema, Result, ScalarValue};
use datafusion_expr::expr::Cast;
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::{Expr, ScalarUDF};
use sail_common::datetime::calendar::{
    ticks_per_day, ticks_per_second, unit_rank, unit_scale_factor,
};
use sail_common::datetime::parse::{
    SpecialDatetimeKind, parse_special_datetime, parse_timestamp_string,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::spec::{DayTimeIntervalField, SparkIntervalMetadata};
use sail_common_datafusion::data_type::{
    is_infallible_arrow_cast, needs_interval_field_truncation, needs_time_precision_truncation,
    unwrap_dictionary_and_ree,
};
use sail_common_datafusion::metadata::field_spark_interval_metadata;
use sail_common_datafusion::session::time_zone::{session_ansi_mode, session_time_zone};
use sail_common_datafusion::uuid::is_uuid_field;
use sail_common_datafusion::variant::{is_marked_variant_storage_type, is_variant_storage_field};

use super::SparkCast;
use crate::scalar::datetime::utils::common::{make_timestamp_scalar, scalar_str_ref};

pub(crate) fn list_item_field(dt: &DataType) -> Option<&FieldRef> {
    match dt {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => Some(f),
        _ => None,
    }
}

/// Returns the tick multiplier/divisor for a `Duration` field's Spark `DayTimeIntervalType`
/// `endField`, matching Spark `IntervalUtils.scala:921-937` (`DAY` -> `86_400`, `HOUR` ->
/// `3_600`, `MINUTE` -> `60`, `SECOND` / unqualified -> `1`, scaled by the Arrow `TimeUnit`).
pub(crate) fn day_time_end_field_multiplier(field: &Field) -> i64 {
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

pub(crate) fn fields_match_nested_metadata_and_nullability(src: &Field, dst: &Field) -> bool {
    if src.data_type() != dst.data_type() {
        return false;
    }
    if needs_time_precision_truncation(src, dst) || needs_interval_field_truncation(src, dst) {
        return false;
    }
    if is_variant_storage_field(src) != is_variant_storage_field(dst)
        || is_uuid_field(src) != is_uuid_field(dst)
    {
        return false;
    }
    match (src.data_type(), dst.data_type()) {
        (DataType::Struct(sf), DataType::Struct(df)) => {
            sf.len() == df.len()
                && sf.iter().zip(df.iter()).all(|(s, d)| {
                    s.name() == d.name()
                        && (d.is_nullable() || !s.is_nullable())
                        && fields_match_nested_metadata_and_nullability(s, d)
                })
        }
        (DataType::List(s), DataType::List(d))
        | (DataType::LargeList(s), DataType::LargeList(d))
        | (DataType::ListView(s), DataType::ListView(d))
        | (DataType::LargeListView(s), DataType::LargeListView(d))
        | (DataType::FixedSizeList(s, _), DataType::FixedSizeList(d, _)) => {
            (d.is_nullable() || !s.is_nullable())
                && fields_match_nested_metadata_and_nullability(s, d)
        }
        (DataType::Map(s, s_sorted), DataType::Map(d, d_sorted)) => {
            s_sorted == d_sorted
                && (d.is_nullable() || !s.is_nullable())
                && fields_match_nested_metadata_and_nullability(s, d)
        }
        (DataType::Union(sf, sm), DataType::Union(df, dm)) => {
            sm == dm
                && sf.len() == df.len()
                && sf.iter().zip(df.iter()).all(|((sid, s), (did, d))| {
                    sid == did
                        && (d.is_nullable() || !s.is_nullable())
                        && fields_match_nested_metadata_and_nullability(s, d)
                })
        }
        (DataType::RunEndEncoded(_, s), DataType::RunEndEncoded(_, d)) => {
            (d.is_nullable() || !s.is_nullable())
                && fields_match_nested_metadata_and_nullability(s, d)
        }
        _ => true,
    }
}

fn is_temporal_or_interval(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Duration(_)
            | DataType::Interval(_)
    )
}

pub fn contains_temporal_or_interval_type(dt: &DataType) -> bool {
    match dt {
        d if is_temporal_or_interval(d) => true,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _)
        | DataType::RunEndEncoded(_, f) => contains_temporal_or_interval_type(f.data_type()),
        DataType::Dictionary(_, v) => contains_temporal_or_interval_type(v),
        DataType::Struct(fields) => fields
            .iter()
            .any(|f| contains_temporal_or_interval_type(f.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| contains_temporal_or_interval_type(f.data_type())),
        _ => false,
    }
}

fn is_encoded(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
    )
}

fn is_structural_container(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::Struct(_)
            | DataType::Map(_, _)
            | DataType::Union(_, _)
    )
}

fn has_duplicate_field_names(fields: &Fields) -> bool {
    let mut seen = std::collections::BTreeSet::new();
    fields.iter().any(|f| !seen.insert(f.name().as_str()))
}

/// Returns `true` iff casting `src_field -> dst_field` requires [`SparkCast`] rather than
/// raw Arrow `CastExpr`.
pub fn needs_spark_cast(src_field: &Field, dst_field: &Field, is_try: bool) -> bool {
    let src_dt = src_field.data_type();
    let dst_dt = dst_field.data_type();

    // Zero-copy metadata-only or exact-identity casts stay native O(1) Arrow CastExpr.
    if !is_try
        && src_dt == dst_dt
        && !needs_time_precision_truncation(src_field, dst_field)
        && !needs_interval_field_truncation(src_field, dst_field)
        && is_uuid_field(src_field) == is_uuid_field(dst_field)
        && (is_variant_storage_field(src_field) || is_marked_variant_storage_type(src_dt))
            == (is_variant_storage_field(dst_field) || is_marked_variant_storage_type(dst_dt))
    {
        return false;
    }

    // Same-unit LTZ-to-LTZ timezone-label relabeling (`Timestamp(u, Some(tz1)) -> Timestamp(u, Some(tz2))`)
    // is a zero-copy metadata relabel with identical UTC epoch ticks.
    if !is_try
        && matches!(
            (src_dt, dst_dt),
            (
                DataType::Timestamp(u1, Some(_)),
                DataType::Timestamp(u2, Some(_)),
            ) if u1 == u2
        )
    {
        return false;
    }

    // Lossless native-Arrow integer <-> Date32 reinterpretations have identical semantics to
    // Spark (pure days-since-epoch, zero timezone, zero overflow), and keeping them as native
    // `Expr::Cast` preserves DataFusion's `AggregateStatistics` and `cast_preimage` pruning.
    if !is_try
        && matches!(
            (src_dt, dst_dt),
            (DataType::Int32, DataType::Date32)
                | (DataType::Date32, DataType::Int32 | DataType::Int64)
        )
    {
        return false;
    }

    // P0-2: Unpacking a flat top-level `Dictionary` or `RunEndEncoded` column to an unencoded
    // flat target stays native Arrow `Expr::Cast` whenever the unwrapped `(src_leaf, dst_leaf)`
    // cast is provably infallible in Arrow AND does not itself require Spark semantics. This
    // preserves DataFusion's `unwrap_cast_in_comparison` and Parquet Bloom filter / dictionary
    // equality pushdown on `Dictionary(Int32, Utf8) -> Utf8`, while routing fallible encoded
    // casts (protecting unreferenced malformed dictionary entries), temporal/float-string/Variant
    // encoded casts, casts targeting `Dictionary`/`REE`, and nested encoded containers to SparkCast.
    if is_encoded(src_dt) {
        if is_encoded(dst_dt) {
            return true;
        }
        let unwrapped_src = sail_common_datafusion::data_type::unwrap_encoded_field(src_field);
        let leaf_src = unwrapped_src.data_type();
        if leaf_src.is_nested()
            || dst_dt.is_nested()
            || !is_infallible_arrow_cast(leaf_src, dst_dt)
            || needs_spark_cast(&unwrapped_src, dst_field, is_try)
        {
            return true;
        }
        return false;
    }
    if is_encoded(dst_dt) {
        return true;
    }

    // Variant or UUID storage conversions.
    if is_variant_storage_field(src_field)
        || is_marked_variant_storage_type(src_dt)
        || is_variant_storage_field(dst_field)
        || is_marked_variant_storage_type(dst_dt)
        || is_uuid_field(dst_field)
    {
        return true;
    }

    // #D2: `Boolean <-> Float16` routes through SparkCast for uniform Arrow/Spark coverage.
    if matches!(
        (src_dt, dst_dt),
        (DataType::Boolean, DataType::Float16) | (DataType::Float16, DataType::Boolean)
    ) {
        return true;
    }

    // Any temporal or interval cast (identity without truncation already returned false above).
    if is_temporal_or_interval(src_dt) || is_temporal_or_interval(dst_dt) {
        return true;
    }

    // Any structural container or Spark floating-point value formatted to String (Spark/Java float
    // formatting: `'Infinity'`, `'-Infinity'`, `'1.0E7'`, `'1.0E-6'`; Float16 is Arrow-only and
    // keeps native Arrow formatting).
    if dst_dt.is_string()
        && (is_structural_container(src_dt)
            || matches!(src_dt, DataType::Float32 | DataType::Float64))
    {
        return true;
    }

    // Union casts are not supported natively by Arrow cast.
    if matches!(src_dt, DataType::Union(_, _)) || matches!(dst_dt, DataType::Union(_, _)) {
        return true;
    }

    match (src_dt, dst_dt) {
        (DataType::Map(se, _), DataType::Map(de, _)) => {
            if let (DataType::Struct(sf), DataType::Struct(df)) = (se.data_type(), de.data_type())
                && let ([sk, sv], [dk, dv]) = (sf.as_ref(), df.as_ref())
            {
                // Map key casts must always go through SparkCast to enforce NULL-key rejection
                // even in legacy / TRY_CAST mode.
                return sk.data_type() != dk.data_type()
                    || needs_spark_cast(sk, dk, is_try)
                    || needs_spark_cast(sv, dv, is_try);
            }
            true
        }
        (DataType::Struct(sf), DataType::Struct(df)) => {
            sf.len() != df.len()
                || has_duplicate_field_names(sf)
                || has_duplicate_field_names(df)
                || sf
                    .iter()
                    .zip(df.iter())
                    .any(|(a, b)| needs_spark_cast(a, b, is_try))
        }
        _ if list_item_field(src_dt).is_some() && list_item_field(dst_dt).is_some() => {
            match (list_item_field(src_dt), list_item_field(dst_dt)) {
                (Some(s), Some(d)) => {
                    is_cross_shell_list_types(src_dt, dst_dt) || needs_spark_cast(s, d, is_try)
                }
                _ => true,
            }
        }
        _ => false,
    }
}

pub(crate) fn is_cross_shell_list_types(src_dt: &DataType, dst_dt: &DataType) -> bool {
    list_item_field(src_dt).is_some()
        && list_item_field(dst_dt).is_some()
        && !matches!(
            (src_dt, dst_dt),
            (DataType::List(_), DataType::List(_))
                | (DataType::LargeList(_), DataType::LargeList(_))
                | (
                    DataType::ListView(_),
                    DataType::List(_) | DataType::ListView(_)
                )
                | (
                    DataType::LargeListView(_),
                    DataType::LargeList(_) | DataType::LargeListView(_)
                )
        )
        && !matches!(
            (src_dt, dst_dt),
            (DataType::FixedSizeList(_, a), DataType::FixedSizeList(_, b)) if a == b
        )
}

/// Returns `true` when executing `SparkCast` depends on session `QueryStartTimestamp`
/// (determining `Volatility::Stable` vs `Volatility::Immutable`).
pub fn cast_uses_query_start(
    src_field: &Field,
    dst_field: &Field,
    arg_expr: Option<&Expr>,
) -> bool {
    let src_var = is_variant_storage_field(src_field)
        || is_marked_variant_storage_type(src_field.data_type());
    let dst_var = is_variant_storage_field(dst_field)
        || is_marked_variant_storage_type(dst_field.data_type());
    if src_var && dst_var {
        return false;
    }
    // Check Variant BEFORE `DataType::Struct`, because Variant storage is physically a Struct
    // and `convert_variant_leaf` invokes clock-reading `VariantGet`.
    if src_var {
        return true;
    }

    match src_field.data_type() {
        DataType::Dictionary(_, inner) => {
            let unwrapped = src_field.clone().with_data_type(inner.as_ref().clone());
            return cast_uses_query_start(&unwrapped, dst_field, None);
        }
        DataType::RunEndEncoded(_, inner) => {
            return cast_uses_query_start(inner.as_ref(), dst_field, None);
        }
        _ => {}
    }
    match dst_field.data_type() {
        DataType::Dictionary(_, inner) => {
            let unwrapped = dst_field.clone().with_data_type(inner.as_ref().clone());
            return cast_uses_query_start(src_field, &unwrapped, arg_expr);
        }
        DataType::RunEndEncoded(_, inner) => {
            return cast_uses_query_start(src_field, inner.as_ref(), arg_expr);
        }
        _ => {}
    }

    match (src_field.data_type(), dst_field.data_type()) {
        (DataType::Time32(_) | DataType::Time64(_), DataType::Timestamp(_, _)) => true,
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Timestamp(_, _) | DataType::Date32 | DataType::Date64,
        ) => {
            let Some(Expr::Literal(sv, _)) = arg_expr else {
                return true;
            };
            if sv.is_null() {
                return false;
            }
            let Ok(Some(s)) = scalar_str_ref(sv) else {
                return true;
            };
            if let Some(kind) = parse_special_datetime(s) {
                return kind != SpecialDatetimeKind::Epoch;
            }
            matches!(dst_field.data_type(), DataType::Timestamp(_, _))
                && parse_timestamp_string(s).is_some_and(|p| p.just_time)
        }
        (DataType::Struct(sf), DataType::Struct(df)) => sf
            .iter()
            .zip(df.iter())
            .any(|(s, d)| cast_uses_query_start(s, d, None)),
        (DataType::Map(se, _), DataType::Map(de, _)) => cast_uses_query_start(se, de, None),
        (DataType::Union(sf, _), DataType::Union(df, _)) => sf.iter().any(|(sid, s)| {
            df.iter()
                .find(|(did, _)| *did == sid)
                .is_some_and(|(_, d)| cast_uses_query_start(s, d, None))
        }),
        (DataType::Union(sf, _), _) => sf
            .iter()
            .any(|(_, s)| cast_uses_query_start(s, dst_field, None)),
        (s, d) => match (list_item_field(s), list_item_field(d)) {
            (Some(si), Some(di)) => cast_uses_query_start(si, di, None),
            _ => false,
        },
    }
}

fn literal_timestamp_ticks(expr: &Expr, expected_unit: TimeUnit) -> Option<i64> {
    let value = match expr {
        Expr::Literal(value, _) => value.clone(),
        Expr::Cast(Cast { expr, field }) => match expr.as_ref() {
            Expr::Literal(value, _) => value.cast_to(field.data_type()).ok()?,
            _ => return None,
        },
        _ => return None,
    };
    match (value, expected_unit) {
        (ScalarValue::TimestampSecond(Some(v), _), TimeUnit::Second)
        | (ScalarValue::TimestampMillisecond(Some(v), _), TimeUnit::Millisecond)
        | (ScalarValue::TimestampMicrosecond(Some(v), _), TimeUnit::Microsecond)
        | (ScalarValue::TimestampNanosecond(Some(v), _), TimeUnit::Nanosecond) => Some(v),
        _ => None,
    }
}

/// Computes an exact half-open `[lo, hi)` preimage range on `input_expr` for Spark temporal casts
/// (`NTZ -> LTZ`, `LTZ -> NTZ`, `Timestamp(wide) -> Timestamp(narrow)` Euclidean floor,
/// `Timestamp -> Date32`, and `Date32 -> Timestamp`), enabling Parquet row-group/page pushdown.
pub fn spark_cast_preimage(
    input_expr: &Expr,
    input_type: &DataType,
    target_type: &DataType,
    lit_expr: &Expr,
    spark_tz: Option<SparkTimeZone>,
    is_try: bool,
) -> Result<PreimageResult> {
    match (input_type, target_type) {
        // Same-unit `Timestamp` casts (`NTZ <-> LTZ` or same-family identity).
        (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2)) if u1 == u2 => {
            let Some(lit_ticks) = literal_timestamp_ticks(lit_expr, *u2) else {
                return Ok(PreimageResult::None);
            };
            let start_ticks = match (tz1.is_some(), tz2.is_some()) {
                (true, true) | (false, false) => lit_ticks,
                // `NTZ -> LTZ`
                (false, true) => {
                    let Some(tz) = spark_tz else {
                        return Ok(PreimageResult::None);
                    };
                    if is_try && !tz.is_fixed_zero_offset() {
                        return Ok(PreimageResult::None);
                    }
                    let Some(w) = tz.bijective_monotone_local_ticks(lit_ticks, *u1) else {
                        return Ok(PreimageResult::None);
                    };
                    w
                }
                // `LTZ -> NTZ`
                (true, false) => {
                    let Some(tz) = spark_tz else {
                        return Ok(PreimageResult::None);
                    };
                    if is_try && !tz.is_fixed_zero_offset() {
                        return Ok(PreimageResult::None);
                    }
                    let Some(u) = tz.local_to_utc_ticks(lit_ticks, *u1) else {
                        return Ok(PreimageResult::None);
                    };
                    if tz.utc_to_local_ticks(u, *u1) != Some(lit_ticks)
                        || !tz.is_offset_stable_36h(u, *u1)
                    {
                        return Ok(PreimageResult::None);
                    }
                    u
                }
            };
            let Some(end_ticks) = start_ticks.checked_add(1) else {
                return Ok(PreimageResult::None);
            };
            Ok(PreimageResult::Range {
                expr: input_expr.clone(),
                interval: Box::new(Interval::try_new(
                    make_timestamp_scalar(start_ticks, *u1, tz1.clone()),
                    make_timestamp_scalar(end_ticks, *u1, tz1.clone()),
                )?),
            })
        }
        // Same-family `Timestamp(wide) -> Timestamp(narrow)` Euclidean floor downscaling.
        (DataType::Timestamp(from_u, tz1), DataType::Timestamp(to_u, tz2))
            if tz1.is_some() == tz2.is_some() && unit_rank(*from_u) > unit_rank(*to_u) =>
        {
            let Some(target_ticks) = literal_timestamp_ticks(lit_expr, *to_u) else {
                return Ok(PreimageResult::None);
            };
            let factor = unit_scale_factor(*from_u, *to_u);
            let Some(lo) = target_ticks.checked_mul(factor) else {
                return Ok(PreimageResult::None);
            };
            let Some(hi) = lo.checked_add(factor) else {
                return Ok(PreimageResult::None);
            };
            Ok(PreimageResult::Range {
                expr: input_expr.clone(),
                interval: Box::new(Interval::try_new(
                    make_timestamp_scalar(lo, *from_u, tz1.clone()),
                    make_timestamp_scalar(hi, *from_u, tz1.clone()),
                )?),
            })
        }
        // `Timestamp -> Date32`
        (DataType::Timestamp(unit, tz_opt), DataType::Date32) => {
            let Expr::Literal(ScalarValue::Date32(Some(target_days)), _) = lit_expr else {
                return Ok(PreimageResult::None);
            };
            if is_try && matches!(unit, TimeUnit::Second | TimeUnit::Millisecond) {
                return Ok(PreimageResult::None);
            }
            let (lo, hi, label) = if tz_opt.is_some() {
                let Some(tz) = spark_tz else {
                    return Ok(PreimageResult::None);
                };
                let Some((lo, hi)) = tz.date_utc_bounds_ticks(*target_days, *unit) else {
                    return Ok(PreimageResult::None);
                };
                if !(lo < hi
                    && tz.is_offset_stable_36h(lo, *unit)
                    && tz.is_offset_stable_36h(hi, *unit))
                {
                    return Ok(PreimageResult::None);
                }
                (lo, hi, Some(Arc::from("UTC")))
            } else {
                let Some(next_days) = target_days.checked_add(1) else {
                    return Ok(PreimageResult::None);
                };
                let tpd = i128::from(ticks_per_day(*unit));
                let (Ok(lo), Ok(hi)) = (
                    i64::try_from(i128::from(*target_days) * tpd),
                    i64::try_from(i128::from(next_days) * tpd),
                ) else {
                    return Ok(PreimageResult::None);
                };
                (lo, hi, None)
            };
            Ok(PreimageResult::Range {
                expr: input_expr.clone(),
                interval: Box::new(Interval::try_new(
                    make_timestamp_scalar(lo, *unit, label.clone()),
                    make_timestamp_scalar(hi, *unit, label),
                )?),
            })
        }
        // `Date32 -> Timestamp` (when monotone and non-try)
        (DataType::Date32, DataType::Timestamp(unit, tz_opt)) if !is_try => {
            let Some(lit_ticks) = literal_timestamp_ticks(lit_expr, *unit) else {
                return Ok(PreimageResult::None);
            };
            let (days, is_exact_midnight) = if tz_opt.is_some() {
                let Some(tz) = spark_tz else {
                    return Ok(PreimageResult::None);
                };
                if !tz.is_offset_stable_36h(lit_ticks, *unit) {
                    return Ok(PreimageResult::None);
                }
                let Some(d) = tz.utc_ticks_to_days(lit_ticks, *unit) else {
                    return Ok(PreimageResult::None);
                };
                let Some((lo, hi)) = tz.date_utc_bounds_ticks(d, *unit) else {
                    return Ok(PreimageResult::None);
                };
                if !(lo < hi
                    && lit_ticks >= lo
                    && lit_ticks < hi
                    && tz.is_offset_stable_36h(lo, *unit)
                    && tz.is_offset_stable_36h(hi, *unit))
                {
                    return Ok(PreimageResult::None);
                }
                (d, lit_ticks == lo)
            } else {
                let tpd = ticks_per_day(*unit);
                let Ok(d) = i32::try_from(lit_ticks.div_euclid(tpd)) else {
                    return Ok(PreimageResult::None);
                };
                (d, lit_ticks.rem_euclid(tpd) == 0)
            };
            let Some(next_day) = days.checked_add(1) else {
                return Ok(PreimageResult::None);
            };
            let (lo_d, hi_d) = if is_exact_midnight {
                (days, next_day)
            } else {
                (next_day, next_day)
            };
            Ok(PreimageResult::Range {
                expr: input_expr.clone(),
                interval: Box::new(Interval::try_new(
                    ScalarValue::Date32(Some(lo_d)),
                    ScalarValue::Date32(Some(hi_d)),
                )?),
            })
        }
        _ => Ok(PreimageResult::None),
    }
}

/// Computes the Spark store-assignment target type (`Cast.canANSIStoreAssign`, SPARK-57303)
/// when `input` and `target` differ in `TIMESTAMP <-> TIMESTAMP_NTZ` or `TimeUnit` (permitting
/// widening always and narrowing only when `allow_narrowing` is `true`) at top-level or nested
/// inside `Struct`/`List*`/`FixedSizeList`/`Map`, peeling `Dictionary`/`RunEndEncoded` at any
/// depth (leaf or container).
pub fn store_assignment_timestamp_target_type(
    input: &DataType,
    target: &DataType,
    allow_narrowing: bool,
    case_sensitive: bool,
) -> Result<Option<DataType>> {
    let input_unwrapped = unwrap_dictionary_and_ree(input);

    match (input_unwrapped, target) {
        (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2)) => {
            let needs_change = tz1.is_some() != tz2.is_some() || u1 != u2;
            if needs_change && (allow_narrowing || unit_rank(*u1) <= unit_rank(*u2)) {
                return Ok(Some(DataType::Timestamp(
                    *u2,
                    tz2.is_some().then(|| Arc::from("UTC")),
                )));
            }
            Ok(None)
        }
        (DataType::Struct(in_fields), DataType::Struct(tgt_fields)) => {
            let mut changed = false;
            let mut out_fields = Vec::with_capacity(in_fields.len());
            for in_f in in_fields.iter() {
                let matched = tgt_fields.iter().find(|tf| {
                    if case_sensitive {
                        tf.name() == in_f.name()
                    } else {
                        tf.name().eq_ignore_ascii_case(in_f.name())
                    }
                });
                if let Some(tf) = matched
                    && let Some(new_dt) = store_assignment_timestamp_target_type(
                        in_f.data_type(),
                        tf.data_type(),
                        allow_narrowing,
                        case_sensitive,
                    )?
                {
                    changed = true;
                    out_fields.push(Arc::new(in_f.as_ref().clone().with_data_type(new_dt)));
                } else {
                    out_fields.push(Arc::clone(in_f));
                }
            }
            Ok(changed.then(|| DataType::Struct(Fields::from(out_fields))))
        }
        (DataType::Map(in_e, sorted), DataType::Map(tgt_e, _)) => {
            let Some(new_e_dt) = store_assignment_timestamp_target_type(
                in_e.data_type(),
                tgt_e.data_type(),
                allow_narrowing,
                case_sensitive,
            )?
            else {
                return Ok(None);
            };
            let new_e = Arc::new(in_e.as_ref().clone().with_data_type(new_e_dt));
            Ok(Some(DataType::Map(new_e, *sorted)))
        }
        _ => match (list_item_field(input_unwrapped), list_item_field(target)) {
            (Some(in_item), Some(tgt_item)) => {
                let Some(new_dt) = store_assignment_timestamp_target_type(
                    in_item.data_type(),
                    tgt_item.data_type(),
                    allow_narrowing,
                    case_sensitive,
                )?
                else {
                    return Ok(None);
                };
                let new_item = Arc::new(in_item.as_ref().clone().with_data_type(new_dt));
                Ok(Some(match input_unwrapped {
                    DataType::List(_) => DataType::List(new_item),
                    DataType::LargeList(_) => DataType::LargeList(new_item),
                    DataType::ListView(_) => DataType::ListView(new_item),
                    DataType::LargeListView(_) => DataType::LargeListView(new_item),
                    DataType::FixedSizeList(_, n) => DataType::FixedSizeList(new_item, *n),
                    _ => return Ok(None),
                }))
            }
            _ => Ok(None),
        },
    }
}

/// Builds a `PhysicalExpr` coercing column `col_name` (of `input_field`) to `target_dt` under
/// `session`'s active `SparkSessionTimeZone` & `enable_ansi_mode` via unified `SparkCast`.
pub fn build_store_assignment_timestamp_physical_expr(
    session: &dyn Session,
    df_schema: &DFSchema,
    col_name: &str,
    input_field: &Field,
    target_dt: &DataType,
) -> Result<Arc<dyn PhysicalExpr>> {
    let options = session.config_options();
    let tz = session_time_zone(options).map(Arc::from);
    let ansi_mode = session_ansi_mode(options);
    let target_field = Arc::new(
        input_field
            .clone()
            .with_data_type(target_dt.clone())
            .with_nullable(input_field.is_nullable()),
    );
    let udf = SparkCast::for_cast(input_field, target_field, None, tz, ansi_mode, false);
    let logical_expr = ScalarUDF::from(udf).call(vec![Expr::Column(Column::from_name(col_name))]);
    session.create_physical_expr(logical_expr, df_schema)
}

/// Returns `true` when `SparkCast` on `(src_leaf, dst_leaf)` is monotonically non-decreasing
/// over non-null endpoints under `parsed_tz` (shared by `output_ordering` and `evaluate_bounds`).
pub(crate) fn is_monotone_spark_cast(
    src_leaf: &DataType,
    dst_leaf: &DataType,
    parsed_tz: Option<SparkTimeZone>,
    is_try: bool,
) -> bool {
    if is_try {
        return false;
    }
    let is_fixed_tz = parsed_tz.is_some_and(|tz| tz.fixed_offset_secs().is_some());
    match (src_leaf, dst_leaf) {
        (DataType::Date32, DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)) => {
            !matches!(dst_leaf, DataType::Timestamp(_, Some(_))) || is_fixed_tz
        }
        (DataType::Date64, DataType::Date32 | DataType::Date64) => true,
        (DataType::Timestamp(_, tz1), DataType::Date32) => tz1.is_none() || is_fixed_tz,
        (DataType::Timestamp(_, tz1), DataType::Timestamp(_, tz2)) => {
            tz1.is_some() == tz2.is_some() || is_fixed_tz
        }
        (DataType::Time32(_) | DataType::Time64(_), DataType::Time32(_) | DataType::Time64(_)) => {
            true
        }
        (DataType::Duration(_), DataType::Duration(_))
        | (
            DataType::Interval(IntervalUnit::YearMonth),
            DataType::Interval(IntervalUnit::YearMonth),
        ) => true,
        _ => false,
    }
}
