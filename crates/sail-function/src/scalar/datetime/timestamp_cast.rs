// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowNativeTypeOp, AsArray, BooleanArray, Date32Array, Decimal128Array,
    FixedSizeListArray, GenericStringBuilder, IntervalYearMonthArray, OffsetSizeTrait,
    PrimitiveArray, PrimitiveBuilder, RecordBatch, RecordBatchOptions, StringViewBuilder,
    new_empty_array, new_null_array,
};
use arrow::buffer::{NullBuffer, ScalarBuffer};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{
    ArrowTimestampType, DataType, Date32Type, Date64Type, Decimal32Type, Decimal64Type,
    Decimal128Type, Decimal256Type, DecimalType, Field, FieldRef, Fields, Float16Type, Float32Type,
    Float64Type, Int32Type, Int64Type, IntervalUnit, Metadata, SchemaRef, TimeUnit, i256,
};
use datafusion::catalog::Session;
use datafusion::physical_expr::PhysicalExpr;
use datafusion_common::config::ConfigOptions;
use datafusion_common::{
    Column, DFSchema, Result, ScalarValue, exec_datafusion_err, exec_err, internal_err,
};
use datafusion_expr::expr::Cast;
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use parquet_variant_compute::{GetOptions, variant_get};
use sail_common::datetime::calendar::{
    MICROS_PER_DAY, MILLIS_PER_DAY, NANOS_PER_SECOND, civil_from_days, ticks_per_day,
    ticks_per_second, unit_rank, unit_scale_factor, write_iso_date, write_iso_time,
    write_iso_timestamp_with_span,
};
use sail_common::datetime::parse::{
    SpecialDatetimeKind, TimestampParseCache, TimestampParseOptions, evaluate_special_date,
    evaluate_special_timestamp, parse_date_string, parse_iso_timestamp_ticks_with_cache,
    parse_special_datetime, parse_time_nanoseconds, parse_timestamp_string,
};
use sail_common::datetime::timezone::{LocalSafeSpan, SparkTimeZone, UtcSpan};
use sail_common::spec::{DayTimeIntervalField, SparkIntervalMetadata, YearMonthIntervalField};
use sail_common_datafusion::array::placeholder::placeholder_array;
use sail_common_datafusion::array::record_batch::{
    cast_record_batch_positionally, cast_timestamp_array_tz_and_unit_masked,
    cast_with_options_euclid, relabel_array, transform_arrow_array_with_fields,
};
use sail_common_datafusion::data_type::{
    can_null_safe_cast_to_decimal, decimal_params, logical_values_nullable,
    unwrap_dictionary_and_ree, unwrap_encoded_field,
};
use sail_common_datafusion::display::{
    ArrayFormatter, FormatOptions, spark_f32_to_string, spark_f64_to_string,
};
use sail_common_datafusion::metadata::{
    field_spark_interval_metadata, field_time_precision, time_precision_for_data_type,
};
use sail_common_datafusion::session::time_zone::{
    effective_query_start_utc_micros, session_ansi_mode, session_time_zone,
};
use sail_common_datafusion::uuid::{UuidCast, is_uuid_field};
use sail_common_datafusion::variant::{is_marked_variant_storage_type, is_variant_storage_field};

use crate::error::invalid_arg_count_exec_err;
use crate::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use crate::scalar::conversion::float_to_decimal::FloatToDecimal;
use crate::scalar::datetime::interval::{
    CalendarInterval, DayTimeInterval, YearMonthInterval, YearMonthIntervalMonths,
};
use crate::scalar::datetime::time::{
    finish_time_array_from_nanos, timestamp_ticks_to_tod_nanos, truncate_nanos,
};
use crate::scalar::datetime::timestamp::numeric::{
    NumericTimestampMode, eval_temporal_to_numeric_array, timestamp_from_seconds,
};
use crate::scalar::datetime::utils::common::{
    PinnedTimeZone, StringArgAccessor, finish_timestamp_array, make_timestamp_scalar,
    resolve_pinned_tz, scalar_str_ref, time_tick_i64, with_time_array, with_timestamp_array,
    with_timestamp_unit, wrap_columnar_output,
};
use crate::scalar::variant::cast_to_variant::{CastToVariant, align_variant_storage_array};
use crate::scalar::variant::variant_get::VariantGet;

// ---------------------------------------------------------------------------
// Public metadata & nullability / volatility / preimage classification helpers
// ---------------------------------------------------------------------------

/// Returns the tick multiplier/divisor for a `Duration` field's Spark `DayTimeIntervalType`
/// `endField`, matching Spark `IntervalUtils.scala:921-937` (`DAY` -> `86_400`, `HOUR` ->
/// `3_600`, `MINUTE` -> `60`, `SECOND` / unqualified -> `1`, scaled by the Arrow `TimeUnit`).
fn day_time_end_field_multiplier(field: &Field) -> i64 {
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

/// Returns `true` when casting `source_field -> target_field` requires truncating `TIME(p)`
/// fractional precision (`source_p > target_p`).
pub fn needs_time_precision_truncation(source_field: &Field, target_field: &Field) -> bool {
    matches!(
        (
            field_time_precision(source_field),
            field_time_precision(target_field)
        ),
        (Some(sp), Some(tp)) if sp > tp
    )
}

/// Returns `true` when casting `source_field -> target_field` requires truncating Spark interval
/// sub-fields (e.g. `INTERVAL DAY TO SECOND -> INTERVAL DAY TO HOUR` or `YEAR TO MONTH -> YEAR`).
pub fn needs_interval_field_truncation(source_field: &Field, target_field: &Field) -> bool {
    let (src_dt, dst_dt) = (
        unwrap_dictionary_and_ree(source_field.data_type()),
        unwrap_dictionary_and_ree(target_field.data_type()),
    );
    match (src_dt, dst_dt) {
        (DataType::Duration(_), DataType::Duration(_)) => {
            let dst_mul = day_time_end_field_multiplier(target_field);
            let src_mul = day_time_end_field_multiplier(source_field);
            dst_mul > src_mul
        }
        (
            DataType::Interval(IntervalUnit::YearMonth),
            DataType::Interval(IntervalUnit::YearMonth),
        ) => {
            let dst_year_only = matches!(
                field_spark_interval_metadata(target_field).ok().flatten(),
                Some(SparkIntervalMetadata::YearMonth {
                    end_field: YearMonthIntervalField::Year,
                    ..
                })
            );
            let src_year_only = matches!(
                field_spark_interval_metadata(source_field).ok().flatten(),
                Some(SparkIntervalMetadata::YearMonth {
                    end_field: YearMonthIntervalField::Year,
                    ..
                })
            );
            dst_year_only && !src_year_only
        }
        _ => false,
    }
}

fn fields_match_nested_metadata_and_nullability(src: &Field, dst: &Field) -> bool {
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

fn is_lossless_primitive_widening(src: &DataType, dst: &DataType) -> bool {
    if let Some((dp, ds)) = decimal_params(dst) {
        return can_null_safe_cast_to_decimal(src, dp, ds);
    }
    matches!(
        (src, dst),
        (
            DataType::Boolean,
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float32
                | DataType::Float64
        ) | (
            DataType::Int8,
            DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
        ) | (
            DataType::Int16,
            DataType::Int32 | DataType::Int64 | DataType::Float32 | DataType::Float64
        ) | (
            DataType::Int32,
            DataType::Int64 | DataType::Float32 | DataType::Float64
        ) | (DataType::Int64, DataType::Float32 | DataType::Float64)
            | (
                DataType::UInt8,
                DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Float32
                    | DataType::Float64
            )
            | (
                DataType::UInt16,
                DataType::Int32
                    | DataType::Int64
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Float32
                    | DataType::Float64
            )
            | (
                DataType::UInt32,
                DataType::Int64 | DataType::UInt64 | DataType::Float32 | DataType::Float64
            )
            | (DataType::UInt64, DataType::Float32 | DataType::Float64)
            | (DataType::Float16, DataType::Float32 | DataType::Float64)
            | (DataType::Float32, DataType::Float64)
            | (DataType::Utf8, DataType::LargeUtf8 | DataType::Utf8View)
            | (DataType::LargeUtf8, DataType::Utf8View)
            | (DataType::Utf8View, DataType::LargeUtf8)
            | (
                DataType::Binary,
                DataType::LargeBinary | DataType::BinaryView
            )
            | (DataType::LargeBinary, DataType::BinaryView)
            | (DataType::BinaryView, DataType::LargeBinary)
            | (
                DataType::FixedSizeBinary(_),
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView
            )
    )
}

/// Canonical single-pass classification of Spark cast nullability, strictness, and fallibility
/// across ANSI, Legacy, and TRY modes (matches Spark `Cast.scala:548-575, 774-784` and
/// `UpCastRule.scala:32-75` intersected with Sail's runtime infallibility guarantees).
#[derive(Debug, Clone, Copy)]
struct CastSemantics {
    /// Spark `Cast.forceNullable(from, to)` under non-TRY `CAST`.
    forces_nullable_spark: bool,
    /// Can map a non-null input value to `NULL` in legacy mode (`!ansi_mode && !is_try`).
    produces_null_in_legacy: bool,
    /// Can map a non-null input value to `NULL` in ANSI mode (`ansi_mode && !is_try`).
    produces_null_in_ansi: bool,
    /// Can raise a runtime error in legacy mode (`!ansi_mode && !is_try`).
    throws_in_legacy: bool,
    /// Can raise a runtime error in ANSI mode (`ansi_mode && !is_try`).
    throws_in_ansi: bool,
    /// Can raise a runtime error even under `TRY_CAST` (e.g. `Map` key cast producing NULL key).
    throws_in_try: bool,
    /// Spark `Cast.canUpCast(from, to)` AND provably unable to return `NULL` under `TRY_CAST`.
    is_infallible_try_upcast: bool,
}

impl CastSemantics {
    const IDENTITY: Self = Self {
        forces_nullable_spark: false,
        produces_null_in_legacy: false,
        produces_null_in_ansi: false,
        throws_in_legacy: false,
        throws_in_ansi: false,
        throws_in_try: false,
        is_infallible_try_upcast: true,
    };

    const TOTAL: Self = Self {
        is_infallible_try_upcast: false,
        ..Self::IDENTITY
    };

    const fn fallible_ansi(forces_nullable_spark: bool) -> Self {
        Self {
            forces_nullable_spark,
            produces_null_in_legacy: true,
            throws_in_ansi: true,
            ..Self::TOTAL
        }
    }

    const fn always_throws(forces_nullable_spark: bool, produces_null_in_legacy: bool) -> Self {
        Self {
            forces_nullable_spark,
            produces_null_in_legacy,
            throws_in_legacy: true,
            throws_in_ansi: true,
            ..Self::TOTAL
        }
    }

    #[inline]
    fn can_produce_null(self, ansi_mode: bool, is_try: bool) -> bool {
        if is_try {
            !self.is_infallible_try_upcast
        } else if ansi_mode {
            self.produces_null_in_ansi
        } else {
            self.produces_null_in_legacy
        }
    }

    #[inline]
    fn output_nullable(self, ansi_mode: bool, is_try: bool) -> bool {
        if is_try {
            !self.is_infallible_try_upcast
        } else {
            self.forces_nullable_spark || self.can_produce_null(ansi_mode, false)
        }
    }

    #[inline]
    fn can_fail(self, ansi_mode: bool, is_try: bool) -> bool {
        if is_try {
            self.throws_in_try
        } else if ansi_mode {
            self.throws_in_ansi
        } else {
            self.throws_in_legacy
        }
    }

    fn classify(src: &Field, dst: &Field, parsed_tz: Option<SparkTimeZone>) -> Self {
        let src_leaf = unwrap_encoded_field(src);
        let dst_leaf = unwrap_encoded_field(dst);
        let (s, d) = (src_leaf.data_type(), dst_leaf.data_type());

        if d.is_null() {
            return Self {
                produces_null_in_ansi: true,
                throws_in_legacy: !s.is_null(),
                throws_in_ansi: !s.is_null(),
                ..Self::fallible_ansi(false)
            };
        }
        if s.is_null() {
            let non_null_target = !dst.is_nullable();
            return Self {
                produces_null_in_legacy: true,
                throws_in_legacy: non_null_target,
                throws_in_ansi: non_null_target,
                ..Self::TOTAL
            };
        }

        let src_var = is_variant_storage_field(&src_leaf) || is_marked_variant_storage_type(s);
        let dst_var = is_variant_storage_field(&dst_leaf) || is_marked_variant_storage_type(d);
        if src_var && dst_var {
            return Self::IDENTITY;
        }
        if src_var {
            return Self {
                produces_null_in_ansi: true,
                ..Self::always_throws(true, true)
            };
        }
        if dst_var {
            return Self {
                throws_in_try: true,
                ..Self::always_throws(
                    s.is_string() || matches!(s, DataType::Date32 | DataType::Date64),
                    true,
                )
            };
        }
        if is_uuid_field(&dst_leaf) {
            return if is_uuid_field(&src_leaf) && s == d {
                Self::IDENTITY
            } else {
                Self::fallible_ansi(
                    s.is_string() || matches!(s, DataType::Date32 | DataType::Date64),
                )
            };
        }

        // Exact-match non-container leaf shortcut (container identity still recurses so nested
        // metadata/nullability differences and Map key checks remain accurate).
        if s == d && !s.is_nested() {
            let time_precision_differs = matches!(s, DataType::Time32(_) | DataType::Time64(_))
                && field_time_precision(&src_leaf) != field_time_precision(&dst_leaf);
            let is_interval = matches!(
                s,
                DataType::Duration(_) | DataType::Interval(IntervalUnit::YearMonth)
            );
            return Self {
                is_infallible_try_upcast: !time_precision_differs
                    && (is_interval || !needs_interval_field_truncation(&src_leaf, &dst_leaf)),
                ..Self::TOTAL
            };
        }

        // Target is String (`Utf8 | LargeUtf8 | Utf8View`).
        if matches!(d, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) {
            if matches!(
                s,
                DataType::Binary
                    | DataType::LargeBinary
                    | DataType::BinaryView
                    | DataType::FixedSizeBinary(_)
            ) {
                return Self::fallible_ansi(false);
            }
            if let DataType::Union(children, _) = s {
                let mut agg = Self::TOTAL;
                for (_, child) in children.iter() {
                    let c = Self::classify(child, &dst_leaf, parsed_tz);
                    agg.produces_null_in_legacy |= c.produces_null_in_legacy;
                    agg.produces_null_in_ansi |= c.produces_null_in_ansi;
                    agg.throws_in_legacy |= c.throws_in_legacy;
                    agg.throws_in_ansi |= c.throws_in_ansi;
                }
                return agg;
            }
            return Self {
                // Spark `UpCastRule.scala:55-56`: AtomicType & CalendarIntervalType -> String.
                is_infallible_try_upcast: !s.is_nested(),
                ..Self::TOTAL
            };
        }

        // Source is String (`Utf8 | LargeUtf8 | Utf8View`) -> Non-String.
        if s.is_string() {
            let is_binary = matches!(
                d,
                DataType::Binary
                    | DataType::LargeBinary
                    | DataType::BinaryView
                    | DataType::FixedSizeBinary(_)
            );
            return Self {
                forces_nullable_spark: !is_binary,
                produces_null_in_legacy: !is_binary,
                throws_in_legacy: matches!(d, DataType::Interval(_) | DataType::Duration(_)),
                throws_in_ansi: !is_binary,
                is_infallible_try_upcast: matches!(
                    d,
                    DataType::Binary | DataType::LargeBinary | DataType::BinaryView
                ),
                ..Self::TOTAL
            };
        }

        // Containers: recurse once on child fields/elements to combine all invariants.
        if s.is_nested() || d.is_nested() {
            return Self::classify_nested(&src_leaf, &dst_leaf, parsed_tz);
        }

        let tz_is_fixed_zero = parsed_tz.is_some_and(|tz| tz.is_fixed_zero_offset());
        match (s, d) {
            (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2)) => {
                let shifts_tz = tz1.is_some() != tz2.is_some() && !tz_is_fixed_zero;
                let can_overflow = unit_rank(*u1) < unit_rank(*u2) || shifts_tz;
                Self {
                    throws_in_legacy: can_overflow,
                    throws_in_ansi: can_overflow,
                    is_infallible_try_upcast: u1 == u2 && !shifts_tz,
                    ..Self::TOTAL
                }
            }
            (DataType::Date32 | DataType::Date64, DataType::Timestamp(u, tz)) => {
                Self::always_throws(tz.is_none() && *u != TimeUnit::Nanosecond, false)
            }
            (DataType::Timestamp(u, tz), DataType::Date32 | DataType::Date64) => {
                let can_overflow = matches!(u, TimeUnit::Second | TimeUnit::Millisecond);
                Self {
                    forces_nullable_spark: tz.is_none() && *u != TimeUnit::Nanosecond,
                    throws_in_legacy: can_overflow,
                    throws_in_ansi: can_overflow,
                    ..Self::TOTAL
                }
            }
            (DataType::Date32, DataType::Date64) => Self {
                forces_nullable_spark: true,
                ..Self::TOTAL
            },
            (DataType::Date64, DataType::Date32) => Self::always_throws(true, false),
            (DataType::Date32, DataType::Int32 | DataType::Int64)
            | (
                DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::UInt8
                | DataType::UInt16,
                DataType::Date32,
            ) => Self::TOTAL,
            // Legacy `Date -> Boolean` returns NULL; ANSI throws `cast_mismatch` (never NULL).
            (DataType::Date32 | DataType::Date64, _) | (_, DataType::Date32 | DataType::Date64) => {
                Self::fallible_ansi(true)
            }
            (DataType::Int64, DataType::Timestamp(_, Some(_)))
            | (DataType::Timestamp(_, Some(_)), DataType::Int64) => Self::IDENTITY,
            (
                DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Decimal32(..)
                | DataType::Decimal64(..)
                | DataType::Decimal128(..)
                | DataType::Decimal256(..),
                DataType::Timestamp(_, Some(_)),
            )
            | (DataType::Timestamp(_, Some(_)), DataType::Float32 | DataType::Float64) => {
                Self::TOTAL
            }
            (DataType::Boolean, DataType::Timestamp(_, Some(_)))
            | (DataType::Timestamp(_, Some(_)), DataType::Boolean) => Self {
                throws_in_ansi: true,
                ..Self::TOTAL
            },
            (
                DataType::Float16 | DataType::Float32 | DataType::Float64,
                DataType::Timestamp(_, _),
            )
            | (DataType::Timestamp(_, _), DataType::Int8 | DataType::Int16 | DataType::Int32)
            | (DataType::Time32(_) | DataType::Time64(_), DataType::Int8 | DataType::Int16) => {
                Self::fallible_ansi(true)
            }
            (
                DataType::Time32(_) | DataType::Time64(_),
                DataType::Time32(_) | DataType::Time64(_),
            ) => Self {
                is_infallible_try_upcast: s == d
                    && field_time_precision(&src_leaf) == field_time_precision(&dst_leaf),
                ..Self::TOTAL
            },
            (DataType::Time32(_) | DataType::Time64(_), DataType::Timestamp(_, _)) => {
                Self::always_throws(false, false)
            }
            (DataType::Time32(_) | DataType::Time64(_), DataType::Int32 | DataType::Int64)
            | (DataType::Duration(_), DataType::Int64)
            | (DataType::Interval(IntervalUnit::YearMonth), DataType::Int32 | DataType::Int64) => {
                Self::TOTAL
            }
            (DataType::Duration(u1), DataType::Duration(u2)) => {
                let downscale_or_same = unit_rank(*u1) >= unit_rank(*u2);
                Self {
                    produces_null_in_legacy: !downscale_or_same,
                    throws_in_legacy: !downscale_or_same,
                    throws_in_ansi: !downscale_or_same,
                    is_infallible_try_upcast: downscale_or_same,
                    ..Self::TOTAL
                }
            }
            (_, DataType::Interval(IntervalUnit::MonthDayNano)) => Self::always_throws(true, true),
            (DataType::Interval(_) | DataType::Duration(_), _)
            | (_, DataType::Interval(_) | DataType::Duration(_)) => Self::always_throws(
                decimal_params(d).is_some_and(|(p, sc)| !can_null_safe_cast_to_decimal(s, p, sc)),
                true,
            ),
            _ => {
                let lossless = is_lossless_primitive_widening(s, d);
                let forces_nullable = decimal_params(d)
                    .is_some_and(|(p, sc)| !can_null_safe_cast_to_decimal(s, p, sc))
                    || (matches!(
                        s,
                        DataType::Float16
                            | DataType::Float32
                            | DataType::Float64
                            | DataType::Decimal32(..)
                            | DataType::Decimal64(..)
                            | DataType::Decimal128(..)
                            | DataType::Decimal256(..)
                    ) && d.is_integer());
                Self {
                    forces_nullable_spark: forces_nullable,
                    produces_null_in_legacy: !lossless,
                    throws_in_ansi: !lossless,
                    ..Self::TOTAL
                }
            }
        }
    }

    fn classify_nested(
        src_leaf: &Field,
        dst_leaf: &Field,
        parsed_tz: Option<SparkTimeZone>,
    ) -> Self {
        let (s, d) = (src_leaf.data_type(), dst_leaf.data_type());
        let mut out = Self::TOTAL;
        let mut merge_child = |a: &Field, b: &Field| {
            let c = Self::classify(a, b, parsed_tz);
            let narrows_null = !b.is_nullable() && a.is_nullable();
            out.throws_in_legacy |= narrows_null || c.throws_in_legacy;
            out.throws_in_ansi |= narrows_null || c.throws_in_ansi;
            out.throws_in_try |= c.throws_in_try;
        };
        match (s, d) {
            (DataType::Struct(sf), DataType::Struct(df)) if sf.len() == df.len() => {
                for (a, b) in sf.iter().zip(df.iter()) {
                    merge_child(a, b);
                }
                out
            }
            (DataType::Map(se, _), DataType::Map(de, _)) => {
                match (se.data_type(), de.data_type()) {
                    (DataType::Struct(sf), DataType::Struct(df))
                        if sf.len() == 2 && df.len() == 2 =>
                    {
                        let (Some(sk), Some(dk), Some(sv), Some(dv)) =
                            (sf.first(), df.first(), sf.get(1), df.get(1))
                        else {
                            return Self {
                                throws_in_try: true,
                                ..Self::always_throws(false, true)
                            };
                        };
                        let key_sem = Self::classify(sk, dk, parsed_tz);
                        let val_sem = Self::classify(sv, dv, parsed_tz);
                        let key_diff = sk.data_type() != dk.data_type();
                        let key_null_non_try = key_diff && key_sem.produces_null_in_legacy;
                        let key_null_try = key_diff && !key_sem.is_infallible_try_upcast;
                        let narrows_null = (!dk.is_nullable() && sk.is_nullable())
                            || (!dv.is_nullable() && sv.is_nullable());
                        Self {
                            produces_null_in_legacy: key_sem.produces_null_in_legacy,
                            throws_in_legacy: key_null_non_try
                                || narrows_null
                                || key_sem.throws_in_legacy
                                || val_sem.throws_in_legacy,
                            throws_in_ansi: key_null_non_try
                                || narrows_null
                                || key_sem.throws_in_ansi
                                || val_sem.throws_in_ansi,
                            throws_in_try: key_null_try
                                || key_sem.throws_in_try
                                || val_sem.throws_in_try,
                            ..Self::TOTAL
                        }
                    }
                    _ => Self {
                        throws_in_try: true,
                        ..Self::always_throws(false, true)
                    },
                }
            }
            (DataType::Union(sf, sm), DataType::Union(df, dm))
                if sm == dm && sf.len() == df.len() =>
            {
                for (sid, a) in sf.iter() {
                    if let Some((_, b)) = df.iter().find(|(did, _)| *did == sid) {
                        let c = Self::classify(a, b, parsed_tz);
                        out.produces_null_in_legacy |= c.produces_null_in_legacy;
                        out.produces_null_in_ansi |= c.produces_null_in_ansi;
                        out.throws_in_legacy |= c.throws_in_legacy;
                        out.throws_in_ansi |= c.throws_in_ansi;
                        out.throws_in_try |= c.throws_in_try;
                    } else {
                        out.produces_null_in_legacy = true;
                        out.throws_in_legacy = true;
                        out.throws_in_ansi = true;
                    }
                }
                out
            }
            (DataType::Union(sf, _), _) => {
                for (_, a) in sf.iter() {
                    let c = Self::classify(a, dst_leaf, parsed_tz);
                    out.produces_null_in_legacy |= c.produces_null_in_legacy;
                    out.produces_null_in_ansi |= c.produces_null_in_ansi;
                    out.throws_in_legacy |= c.throws_in_legacy;
                    out.throws_in_ansi |= c.throws_in_ansi;
                    out.throws_in_try |= c.throws_in_try;
                }
                out
            }
            (DataType::FixedSizeList(si, sn), DataType::FixedSizeList(di, dn)) if sn == dn => {
                merge_child(si, di);
                out.produces_null_in_legacy = true;
                out
            }
            _ => match (list_item_field(s), list_item_field(d)) {
                (Some(si), Some(di)) => {
                    merge_child(si, di);
                    let cross_to_fsl = matches!(d, DataType::FixedSizeList(_, _));
                    let same_var_shell = matches!(
                        (s, d),
                        (DataType::List(_), DataType::List(_))
                            | (DataType::LargeList(_), DataType::LargeList(_))
                            | (DataType::ListView(_), DataType::ListView(_))
                            | (DataType::LargeListView(_), DataType::LargeListView(_))
                    );
                    out.produces_null_in_legacy = !same_var_shell;
                    out.throws_in_legacy |= cross_to_fsl;
                    out.throws_in_ansi |= cross_to_fsl;
                    out
                }
                _ => Self::always_throws(false, true),
            },
        }
    }
}

/// Returns `true` when executing `SparkCast` depends on session `QueryStartTimestamp`
/// (determining `Volatility::Stable` vs `Volatility::Immutable`).
fn cast_uses_query_start(src_field: &Field, dst_field: &Field, arg_expr: Option<&Expr>) -> bool {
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

    // Independently unwrap single-side `Dictionary` / `RunEndEncoded` on either side, passing
    // `None` for `arg_expr` when `src_field` was encoded.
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
            if matches!(dst_field.data_type(), DataType::Timestamp(_, _))
                && parse_timestamp_string(s).is_some_and(|p| p.just_time)
            {
                return true;
            }
            false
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

// ---------------------------------------------------------------------------
// Unified `SparkCast` UDF
// ---------------------------------------------------------------------------

/// Single unified Spark cast UDF for all scalar and container casts whose semantics differ from
/// raw Arrow `CastExpr`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SparkCast {
    target_field: FieldRef,
    timezone: Option<PinnedTimeZone>,
    ansi_mode: bool,
    is_try: bool,
    uses_query_start: bool,
    strict: bool,
    signature: Signature,
}

impl SparkCast {
    pub fn new(
        target_field: FieldRef,
        timezone: Option<Arc<str>>,
        ansi_mode: bool,
        is_try: bool,
        uses_query_start: bool,
        strict: bool,
    ) -> Self {
        let volatility = if uses_query_start {
            Volatility::Stable
        } else {
            Volatility::Immutable
        };
        Self {
            target_field,
            timezone: PinnedTimeZone::from_opt(timezone),
            ansi_mode,
            is_try,
            uses_query_start,
            strict,
            signature: Signature::any(1, volatility),
        }
    }

    /// Constructs a `SparkCast` computing `uses_query_start` and `strict` automatically from the
    /// exact source/target fields and optional operand expression.
    pub fn for_cast(
        source_field: &Field,
        target_field: FieldRef,
        arg_expr: Option<&Expr>,
        timezone: Option<Arc<str>>,
        ansi_mode: bool,
        is_try: bool,
    ) -> Self {
        let uses_query_start = cast_uses_query_start(source_field, target_field.as_ref(), arg_expr);
        let pinned_tz = PinnedTimeZone::from_opt(timezone);
        let sem = CastSemantics::classify(
            source_field,
            target_field.as_ref(),
            pinned_tz.as_ref().and_then(PinnedTimeZone::parsed),
        );
        let produces_null = sem.can_produce_null(ansi_mode, is_try);
        let strict = !produces_null
            && !source_field.data_type().is_null()
            && !logical_values_nullable(source_field.data_type());
        let volatility = if uses_query_start {
            Volatility::Stable
        } else {
            Volatility::Immutable
        };
        Self {
            target_field,
            timezone: pinned_tz,
            ansi_mode,
            is_try,
            uses_query_start,
            strict,
            signature: Signature::any(1, volatility),
        }
    }

    pub fn target_field(&self) -> &FieldRef {
        &self.target_field
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_ref().map(PinnedTimeZone::as_str)
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    pub fn uses_query_start(&self) -> bool {
        self.uses_query_start
    }

    pub fn is_strict_cast(&self) -> bool {
        self.strict
    }

    pub fn null_on_error(&self) -> bool {
        self.is_try || !self.ansi_mode
    }

    #[inline]
    fn parsed_tz(&self) -> Option<SparkTimeZone> {
        self.timezone.as_ref().and_then(PinnedTimeZone::parsed)
    }

    /// Returns `true` when evaluating this cast on `input_dt` can raise a runtime error
    /// (including ANSI parse/overflow errors and `Map` key casts that can produce `NULL` keys).
    pub fn can_fail(&self, input_dt: &DataType) -> bool {
        let src_field = Field::new("arg", input_dt.clone(), true);
        CastSemantics::classify(&src_field, &self.target_field, self.parsed_tz())
            .can_fail(self.ansi_mode, self.is_try)
    }

    fn resolve_timezone_arc(&self, config: &ConfigOptions) -> Arc<str> {
        self.timezone
            .as_ref()
            .map(|tz| Arc::clone(tz.as_arc()))
            .or_else(|| session_time_zone(config).map(Arc::from))
            .unwrap_or_else(|| Arc::from("UTC"))
    }
}

impl ScalarUDFImpl for SparkCast {
    fn name(&self) -> &str {
        "spark_cast"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [source] = args.arg_fields else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                args.arg_fields.len(),
            ));
        };
        let sem = CastSemantics::classify(source, &self.target_field, self.parsed_tz());
        let nullable = source.is_nullable()
            || logical_values_nullable(source.data_type())
            || sem.output_nullable(self.ansi_mode, self.is_try);
        Ok(Arc::new(
            self.target_field
                .as_ref()
                .clone()
                .with_name(self.name())
                .with_nullable(nullable),
        ))
    }

    fn is_strict(&self) -> bool {
        self.strict
    }

    fn evaluate_bounds(&self, _input: &[&Interval]) -> Result<Interval> {
        Interval::make_unbounded(self.target_field.data_type())
    }

    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> {
        let [input] = inputs else {
            return Ok(SortProperties::Unordered);
        };
        if self.is_try {
            return Ok(SortProperties::Unordered);
        }
        let src_dt = input.range.data_type();
        let src_leaf = unwrap_dictionary_and_ree(&src_dt);
        let dst_leaf = unwrap_dictionary_and_ree(self.target_field.data_type());
        let is_fixed_tz = self
            .parsed_tz()
            .is_some_and(|tz| tz.fixed_offset_secs().is_some());
        let is_monotone = match (src_leaf, dst_leaf) {
            (DataType::Date32, DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)) => {
                !matches!(dst_leaf, DataType::Timestamp(_, Some(_))) || is_fixed_tz
            }
            (DataType::Date64, DataType::Date32 | DataType::Date64) => true,
            (DataType::Timestamp(_, tz1), DataType::Date32) => tz1.is_none() || is_fixed_tz,
            (DataType::Timestamp(_, tz1), DataType::Timestamp(_, tz2)) => {
                tz1.is_some() == tz2.is_some() || is_fixed_tz
            }
            (
                DataType::Time32(_) | DataType::Time64(_),
                DataType::Time32(_) | DataType::Time64(_),
            ) => true,
            _ => false,
        };
        if is_monotone {
            Ok(input.sort_properties)
        } else {
            Ok(SortProperties::Unordered)
        }
    }

    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        let [value_expr] = args else {
            return Ok(PreimageResult::None);
        };
        let input_type = info.get_data_type(value_expr)?;
        let spark_tz = resolve_pinned_tz(self.timezone.as_ref(), info.config_options()).ok();
        spark_cast_preimage(
            value_expr,
            &input_type,
            self.target_field.data_type(),
            lit_expr,
            spark_tz,
            self.is_try,
        )
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [source] = args.args.as_slice() else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                args.args.len(),
            ));
        };
        let is_scalar = matches!(source, ColumnarValue::Scalar(_));
        let fallback_source_field;
        let source_field: &Field = match args.arg_fields.first() {
            Some(f) if f.data_type() == &source.data_type() => f.as_ref(),
            Some(f) => {
                fallback_source_field = reconcile_source_field(f.as_ref(), &source.data_type());
                &fallback_source_field
            }
            None => {
                fallback_source_field = Field::new("arg", source.data_type(), true);
                &fallback_source_field
            }
        };

        // Zero-copy fast path ONLY when types, nested metadata/nullability, TIME precision, and
        // interval sub-field qualifiers all match exactly.
        if source.data_type() == *self.target_field.data_type()
            && fields_match_nested_metadata_and_nullability(
                source_field,
                self.target_field.as_ref(),
            )
        {
            return Ok(source.clone());
        }

        if !is_scalar && args.number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(
                self.target_field.data_type(),
            )));
        }

        let array = source.to_array(if is_scalar { 1 } else { args.number_rows })?;
        let output = if array.is_empty() {
            new_empty_array(self.target_field.data_type())
        } else {
            let spark_tz = resolve_pinned_tz(self.timezone.as_ref(), &args.config_options)?;
            let now_utc_micros = if self.uses_query_start {
                effective_query_start_utc_micros(&args.config_options, None)
            } else {
                0
            };
            let current_date_days = if self.uses_query_start {
                spark_tz.current_date_days(now_utc_micros)
            } else {
                None
            };
            let ctx = SparkCastContext {
                timezone_arc: self.resolve_timezone_arc(&args.config_options),
                spark_tz,
                ansi_mode: self.ansi_mode,
                is_try: self.is_try,
                allow_special: is_scalar,
                now_utc_micros,
                current_date_days,
                config_options: Arc::clone(&args.config_options),
            };
            let cast_options = ctx.cast_options();
            run_spark_cast(
                &array,
                source_field,
                &self.target_field,
                None,
                &cast_options,
                &ctx,
            )?
        };
        wrap_columnar_output(output, is_scalar)
    }
}

// ---------------------------------------------------------------------------
// Shared preimage computation (`SparkCast::preimage` + `SimplifyExpressions`)
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// Store-assignment coercion & batch/scalar convenience helpers
// ---------------------------------------------------------------------------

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

/// Positionally casts every column of `batch` to `target_schema` using Spark semantics
/// (`SparkCast` + positional schema reconciliation).
pub fn cast_record_batch_positionally_spark(
    batch: &RecordBatch,
    target_schema: &SchemaRef,
    timezone: Option<Arc<str>>,
    ansi_mode: bool,
    config_options: &Arc<ConfigOptions>,
) -> Result<RecordBatch> {
    let src_schema = batch.schema();
    if src_schema.fields().len() != target_schema.fields().len() {
        return exec_err!(
            "cannot cast RecordBatch positionally: source has {} columns, target has {}",
            src_schema.fields().len(),
            target_schema.fields().len()
        );
    }
    let num_rows = batch.num_rows();
    let mut interim_fields = Vec::with_capacity(target_schema.fields().len());
    let mut cols = Vec::with_capacity(target_schema.fields().len());
    for ((src_field, dst_field), col_arr) in src_schema
        .fields()
        .iter()
        .zip(target_schema.fields().iter())
        .zip(batch.columns().iter())
    {
        let target_field = Arc::new(
            dst_field
                .as_ref()
                .clone()
                .with_nullable(src_field.is_nullable() || dst_field.is_nullable()),
        );
        let udf = SparkCast::for_cast(
            src_field.as_ref(),
            Arc::clone(&target_field),
            None,
            timezone.clone(),
            ansi_mode,
            false,
        );
        let ret_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: std::slice::from_ref(src_field),
            scalar_arguments: &[None],
        })?;
        let casted = udf
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(Arc::clone(col_arr))],
                arg_fields: vec![Arc::clone(src_field)],
                number_rows: num_rows,
                return_field: Arc::clone(&ret_field),
                config_options: Arc::clone(config_options),
            })?
            .into_array(num_rows)?;
        interim_fields.push(Arc::new(
            dst_field
                .as_ref()
                .clone()
                .with_data_type(casted.data_type().clone())
                .with_nullable(ret_field.is_nullable() || casted.logical_null_count() > 0),
        ));
        cols.push(casted);
    }
    let interim_schema = Arc::new(arrow::datatypes::Schema::new_with_metadata(
        interim_fields,
        target_schema.metadata().clone(),
    ));
    let interim = if cols.is_empty() {
        RecordBatch::try_new_with_options(
            interim_schema,
            cols,
            &RecordBatchOptions::new().with_row_count(Some(num_rows)),
        )?
    } else {
        RecordBatch::try_new(interim_schema, cols)?
    };
    cast_record_batch_positionally(interim, Arc::clone(target_schema))
}

/// Casts a single [`ScalarValue`] from `source_field` to `target_field` using unified `SparkCast`.
pub fn cast_scalar_spark(
    value: &ScalarValue,
    source_field: &Field,
    target_field: &Field,
    timezone: Option<Arc<str>>,
    ansi_mode: bool,
    is_try: bool,
    config_options: &Arc<ConfigOptions>,
) -> Result<ScalarValue> {
    let target_ref: FieldRef = Arc::new(target_field.clone());
    let src_ref: FieldRef = Arc::new(source_field.clone());
    let udf = SparkCast::for_cast(
        source_field,
        Arc::clone(&target_ref),
        None,
        timezone,
        ansi_mode,
        is_try,
    );
    let ret_field = udf.return_field_from_args(ReturnFieldArgs {
        arg_fields: std::slice::from_ref(&src_ref),
        scalar_arguments: &[Some(value)],
    })?;
    match udf.invoke_with_args(ScalarFunctionArgs {
        args: vec![ColumnarValue::Scalar(value.clone())],
        arg_fields: vec![src_ref],
        number_rows: 1,
        return_field: ret_field,
        config_options: Arc::clone(config_options),
    })? {
        ColumnarValue::Scalar(sv) => Ok(sv),
        ColumnarValue::Array(arr) => ScalarValue::try_from_array(arr.as_ref(), 0),
    }
}

// ---------------------------------------------------------------------------
// Internal SparkCast execution context & direct stateless leaf kernels
// ---------------------------------------------------------------------------

struct SparkCastContext {
    timezone_arc: Arc<str>,
    spark_tz: SparkTimeZone,
    ansi_mode: bool,
    is_try: bool,
    allow_special: bool,
    now_utc_micros: i64,
    current_date_days: Option<i32>,
    config_options: Arc<ConfigOptions>,
}

impl SparkCastContext {
    #[inline]
    fn null_on_error(&self) -> bool {
        self.is_try || !self.ansi_mode
    }

    #[inline]
    fn cast_options(&self) -> CastOptions<'static> {
        CastOptions {
            safe: self.null_on_error(),
            ..Default::default()
        }
    }

    #[inline]
    fn effective_now_micros(&self) -> i64 {
        if self.now_utc_micros != 0 {
            self.now_utc_micros
        } else {
            effective_query_start_utc_micros(&self.config_options, None)
        }
    }

    #[inline]
    fn effective_current_date_days(&self) -> i32 {
        self.current_date_days.unwrap_or_else(|| {
            self.spark_tz
                .current_date_days(self.effective_now_micros())
                .unwrap_or(0)
        })
    }

    fn invoke(&self, udf: impl ScalarUDFImpl + 'static, array: &ArrayRef) -> Result<ArrayRef> {
        let arg_field = Field::new("arg", array.data_type().clone(), true);
        self.invoke_with_field(udf, array, &arg_field)
    }

    fn invoke_with_field(
        &self,
        udf: impl ScalarUDFImpl + 'static,
        array: &ArrayRef,
        source_field: &Field,
    ) -> Result<ArrayRef> {
        let udf = ScalarUDF::from(udf);
        let arg_field = if source_field.data_type() == array.data_type() {
            Arc::new(source_field.clone())
        } else {
            Arc::new(
                Field::new("arg", array.data_type().clone(), true)
                    .with_metadata(source_field.metadata().clone()),
            )
        };
        let ret_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: std::slice::from_ref(&arg_field),
            scalar_arguments: &[None],
        })?;
        udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::clone(array))],
            arg_fields: vec![arg_field],
            number_rows: array.len(),
            return_field: ret_field,
            config_options: Arc::clone(&self.config_options),
        })?
        .to_array(array.len())
    }
}

#[inline]
fn cast_mismatch<T>(src: &DataType, tgt: &DataType) -> Result<T> {
    exec_err!("[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast {src} to {tgt}")
}

fn is_container_or_encoding(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Struct(_)
            | DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::Map(_, _)
            | DataType::Dictionary(_, _)
            | DataType::RunEndEncoded(_, _)
            | DataType::Union(_, _)
    )
}

fn list_item_field(dt: &DataType) -> Option<&FieldRef> {
    match dt {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => Some(f),
        _ => None,
    }
}

fn unwrap_schema_encoding<'a>(field: &'a Field, runtime_dt: &DataType) -> (&'a DataType, Metadata) {
    let mut meta = field.metadata().clone();
    let mut schema_dt = field.data_type();
    loop {
        match schema_dt {
            DataType::RunEndEncoded(_, inner)
                if !matches!(runtime_dt, DataType::RunEndEncoded(_, _)) =>
            {
                for (k, v) in inner.metadata() {
                    if !meta.contains_key(k) {
                        meta.insert(k.clone(), v.clone());
                    }
                }
                schema_dt = inner.data_type();
            }
            DataType::Dictionary(_, inner) if !matches!(runtime_dt, DataType::Dictionary(_, _)) => {
                schema_dt = inner.as_ref();
            }
            _ => break,
        }
    }
    (schema_dt, meta)
}

fn reconcile_child_field(schema_field: &Field, runtime_field: &Field) -> FieldRef {
    let runtime_dt = runtime_field.data_type();
    let (schema_dt, mut meta) = unwrap_schema_encoding(schema_field, runtime_dt);
    for (k, v) in runtime_field.metadata() {
        if !meta.contains_key(k) {
            meta.insert(k.clone(), v.clone());
        }
    }
    let dt = reconcile_source_data_type(schema_dt, runtime_dt);
    Arc::new(runtime_field.clone().with_data_type(dt).with_metadata(meta))
}

fn reconcile_struct_fields_positionally(schema_fields: &Fields, runtime_fields: &Fields) -> Fields {
    runtime_fields
        .iter()
        .enumerate()
        .map(|(i, r)| match schema_fields.get(i) {
            Some(s) => reconcile_child_field(s, r),
            None => Arc::clone(r),
        })
        .collect()
}

fn reconcile_source_data_type(schema_dt: &DataType, runtime_dt: &DataType) -> DataType {
    if schema_dt == runtime_dt {
        return schema_dt.clone();
    }
    if let (Some(s), Some(r)) = (list_item_field(schema_dt), list_item_field(runtime_dt)) {
        let item = reconcile_child_field(s, r);
        return match runtime_dt {
            DataType::List(_) => DataType::List(item),
            DataType::LargeList(_) => DataType::LargeList(item),
            DataType::ListView(_) => DataType::ListView(item),
            DataType::LargeListView(_) => DataType::LargeListView(item),
            DataType::FixedSizeList(_, n) => DataType::FixedSizeList(item, *n),
            _ => runtime_dt.clone(),
        };
    }
    match (schema_dt, runtime_dt) {
        (DataType::Struct(sf), DataType::Struct(rf)) if sf.len() == rf.len() => {
            DataType::Struct(reconcile_struct_fields_positionally(sf, rf))
        }
        (DataType::Map(s, _), DataType::Map(r, sorted)) => {
            DataType::Map(reconcile_child_field(s, r), *sorted)
        }
        (DataType::Union(sf, _), DataType::Union(rf, mode)) => {
            let fields = rf
                .iter()
                .map(|(id, r)| {
                    let reconciled = sf
                        .iter()
                        .find(|(sid, _)| *sid == id)
                        .map(|(_, s)| reconcile_child_field(s, r))
                        .unwrap_or_else(|| Arc::clone(r));
                    (id, reconciled)
                })
                .collect();
            DataType::Union(fields, *mode)
        }
        (DataType::Dictionary(_, sv), DataType::Dictionary(rk, rv)) => {
            DataType::Dictionary(rk.clone(), Box::new(reconcile_source_data_type(sv, rv)))
        }
        (DataType::RunEndEncoded(_, sv), DataType::RunEndEncoded(rre, rv)) => {
            DataType::RunEndEncoded(Arc::clone(rre), reconcile_child_field(sv, rv))
        }
        (DataType::Dictionary(_, sv), r) => reconcile_source_data_type(sv, r),
        (s, DataType::Dictionary(rk, rv)) => {
            DataType::Dictionary(rk.clone(), Box::new(reconcile_source_data_type(s, rv)))
        }
        (DataType::RunEndEncoded(_, sv), r) => reconcile_source_data_type(sv.data_type(), r),
        (s, DataType::RunEndEncoded(rre, rv)) => DataType::RunEndEncoded(
            Arc::clone(rre),
            Arc::new(
                rv.as_ref()
                    .clone()
                    .with_data_type(reconcile_source_data_type(s, rv.data_type())),
            ),
        ),
        _ => runtime_dt.clone(),
    }
}

fn reconcile_source_field(field: &Field, array_type: &DataType) -> Field {
    let (schema_dt, meta) = unwrap_schema_encoding(field, array_type);
    let dt = reconcile_source_data_type(schema_dt, array_type);
    field.clone().with_data_type(dt).with_metadata(meta)
}

fn is_cross_shell_list_cast(src_dt: &DataType, tgt_dt: &DataType) -> bool {
    list_item_field(src_dt).is_some()
        && list_item_field(tgt_dt).is_some()
        && !matches!(
            (src_dt, tgt_dt),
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
            (src_dt, tgt_dt),
            (DataType::FixedSizeList(_, a), DataType::FixedSizeList(_, b)) if a == b
        )
}

fn mask_inactive_with_nullif(array: &ArrayRef, active: Option<&NullBuffer>) -> Result<ArrayRef> {
    let Some(mask) = active.filter(|m| m.null_count() > 0) else {
        return Ok(Arc::clone(array));
    };
    if matches!(array.data_type(), DataType::Union(_, _)) {
        return Ok(Arc::clone(array));
    }
    Ok(arrow::compute::nullif(
        array.as_ref(),
        &BooleanArray::new(!mask.inner(), None),
    )?)
}

fn ensure_non_nullable_target_respected(
    converted: &ArrayRef,
    output_field: &Field,
    active: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    if output_field.is_nullable() || converted.logical_null_count() == 0 {
        return Ok(Arc::clone(converted));
    }
    let Some(mask) = active else {
        return exec_err!(
            "Cannot cast null value into non-nullable target field '{}' ({})",
            output_field.name(),
            output_field.data_type()
        );
    };
    if let Some(nulls) = converted.logical_nulls() {
        for i in 0..converted.len() {
            if mask.is_valid(i) && nulls.is_null(i) {
                return exec_err!(
                    "Cannot cast null value into non-nullable target field '{}' ({})",
                    output_field.name(),
                    output_field.data_type()
                );
            }
        }
    }
    let hidden = BooleanArray::new(!mask.inner(), None);
    let fill = placeholder_array(output_field.data_type(), converted.len())?;
    Ok(arrow::compute::kernels::zip::zip(
        &hidden,
        &fill.as_ref(),
        &converted.as_ref(),
    )?)
}

fn run_spark_cast(
    array: &ArrayRef,
    source_field: &Field,
    target_field: &Field,
    active: Option<&NullBuffer>,
    cast_options: &CastOptions<'_>,
    ctx: &SparkCastContext,
) -> Result<ArrayRef> {
    transform_arrow_array_with_fields(
        array,
        source_field,
        target_field,
        active,
        cast_options,
        true,
        &mut |a, sf, tf, m| match spark_cast_leaf_dispatch(a, sf, tf, m, cast_options, ctx)? {
            Some(out) => Ok(Some(ensure_non_nullable_target_respected(&out, tf, m)?)),
            None => Ok(None),
        },
    )
}

fn spark_cast_leaf_dispatch(
    array: &ArrayRef,
    source_field: &Field,
    target_field: &Field,
    active: Option<&NullBuffer>,
    cast_options: &CastOptions<'_>,
    ctx: &SparkCastContext,
) -> Result<Option<ArrayRef>> {
    let (src_dt, tgt_dt) = (array.data_type(), target_field.data_type());
    if src_dt == tgt_dt && fields_match_nested_metadata_and_nullability(source_field, target_field)
    {
        return Ok(Some(Arc::clone(array)));
    }
    if src_dt == &DataType::Null {
        return Ok(Some(new_null_array(tgt_dt, array.len())));
    }
    if let DataType::Dictionary(dk, dv) = tgt_dt
        && !matches!(src_dt, DataType::Dictionary(sk, _) if sk == dk)
    {
        let inner = target_field.clone().with_data_type(dv.as_ref().clone());
        let converted = run_spark_cast(array, source_field, &inner, active, cast_options, ctx)?;
        return Ok(Some(cast_with_options(
            converted.as_ref(),
            tgt_dt,
            cast_options,
        )?));
    }
    if let DataType::RunEndEncoded(dre, dv) = tgt_dt
        && !matches!(src_dt, DataType::RunEndEncoded(sre, _) if sre.data_type() == dre.data_type())
    {
        let inner = if target_field.metadata().is_empty() {
            dv.as_ref().clone()
        } else {
            let mut meta = dv.metadata().clone();
            meta.extend(
                target_field
                    .metadata()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone())),
            );
            dv.as_ref().clone().with_metadata(meta)
        };
        let converted = run_spark_cast(array, source_field, &inner, active, cast_options, ctx)?;
        return Ok(Some(cast_with_options(
            converted.as_ref(),
            tgt_dt,
            cast_options,
        )?));
    }
    if matches!(
        src_dt,
        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
    ) {
        return Ok(None);
    }
    if is_variant_storage_field(target_field) || is_marked_variant_storage_type(tgt_dt) {
        let masked = mask_inactive_with_nullif(array, active)?;
        if is_variant_storage_field(source_field) || is_marked_variant_storage_type(src_dt) {
            if masked.data_type() == tgt_dt {
                return Ok(Some(masked));
            }
            return Ok(Some(Arc::new(align_variant_storage_array(
                masked.as_ref(),
                tgt_dt,
            )?)));
        }
        let converted = ctx.invoke_with_field(CastToVariant::new(), &masked, source_field)?;
        if converted.data_type() == tgt_dt {
            return Ok(Some(converted));
        }
        return Ok(Some(Arc::new(align_variant_storage_array(
            converted.as_ref(),
            tgt_dt,
        )?)));
    }
    if is_variant_storage_field(source_field) || is_marked_variant_storage_type(src_dt) {
        return Ok(Some(convert_variant_leaf(
            &mask_inactive_with_nullif(array, active)?,
            target_field,
            ctx,
        )?));
    }
    if is_uuid_field(target_field) {
        let udf = UuidCast::new(Arc::new(target_field.clone()), ctx.null_on_error());
        return Ok(Some(
            ctx.invoke(udf, &mask_inactive_with_nullif(array, active)?)?,
        ));
    }
    if matches!(
        tgt_dt,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) {
        let out = convert_to_string_leaf(
            &mask_inactive_with_nullif(array, active)?,
            source_field,
            tgt_dt,
            ctx,
        )?;
        return Ok(Some(if matches!(src_dt, DataType::Union(_, _)) {
            mask_inactive_with_nullif(&out, active)?
        } else {
            out
        }));
    }
    if is_cross_shell_list_cast(src_dt, tgt_dt)
        && let Some(tgt_item) = list_item_field(tgt_dt)
    {
        let same_shell_dt = match src_dt {
            DataType::List(_) => DataType::List(Arc::clone(tgt_item)),
            DataType::LargeList(_) => DataType::LargeList(Arc::clone(tgt_item)),
            DataType::FixedSizeList(_, n) => DataType::FixedSizeList(Arc::clone(tgt_item), *n),
            DataType::ListView(_) => DataType::ListView(Arc::clone(tgt_item)),
            DataType::LargeListView(_) => DataType::LargeListView(Arc::clone(tgt_item)),
            _ => return internal_err!("expected list-family source type, got {src_dt}"),
        };
        let same_shell = run_spark_cast(
            array,
            source_field,
            &target_field.clone().with_data_type(same_shell_dt),
            active,
            cast_options,
            ctx,
        )?;
        let same_shell = if matches!(tgt_dt, DataType::FixedSizeList(_, _)) {
            mask_inactive_with_nullif(&same_shell, active)?
        } else {
            same_shell
        };
        if let DataType::FixedSizeList(_, tgt_sz) = tgt_dt
            && !tgt_item.is_nullable()
            && !matches!(src_dt, DataType::FixedSizeList(_, _))
        {
            let nullable_dt = DataType::FixedSizeList(
                Arc::new(tgt_item.as_ref().clone().with_nullable(true)),
                *tgt_sz,
            );
            let casted = cast_with_options(same_shell.as_ref(), &nullable_dt, cast_options)?;
            let fsl = casted
                .as_fixed_size_list_opt()
                .ok_or_else(|| exec_datafusion_err!("expected FixedSizeListArray"))?;
            let elem_len = usize::try_from(*tgt_sz)
                .map_err(|_| exec_datafusion_err!("negative FixedSizeList length: {tgt_sz}"))?;
            let expanded = NullBuffer::union(active, fsl.nulls()).map(|n| n.expand(elem_len));
            let clean =
                ensure_non_nullable_target_respected(fsl.values(), tgt_item, expanded.as_ref())?;
            return Ok(Some(Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::clone(tgt_item),
                *tgt_sz,
                clean,
                fsl.nulls().cloned(),
                fsl.len(),
            )?)));
        }
        return Ok(Some(cast_with_options(
            same_shell.as_ref(),
            tgt_dt,
            cast_options,
        )?));
    }
    if is_container_or_encoding(src_dt) || is_container_or_encoding(tgt_dt) {
        return Ok(None);
    }
    Ok(Some(convert_leaf(
        array,
        source_field,
        target_field,
        active,
        ctx,
    )?))
}

fn convert_variant_leaf(
    array: &ArrayRef,
    target_field: &Field,
    ctx: &SparkCastContext,
) -> Result<ArrayRef> {
    let type_str = match target_field.data_type() {
        DataType::Boolean => Some("boolean".to_string()),
        DataType::Int8 => Some("tinyint".to_string()),
        DataType::Int16 => Some("smallint".to_string()),
        DataType::Int32 => Some("int".to_string()),
        DataType::Int64 => Some("bigint".to_string()),
        DataType::Float32 => Some("float".to_string()),
        DataType::Float64 => Some("double".to_string()),
        DataType::Decimal128(p, s) => Some(format!("decimal({p},{s})")),
        DataType::Utf8 => Some("string".to_string()),
        DataType::Binary => Some("binary".to_string()),
        DataType::Date32 => Some("date".to_string()),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => Some("timestamp_ltz".to_string()),
        DataType::Timestamp(TimeUnit::Microsecond, None) => Some("timestamp_ntz".to_string()),
        dt @ (DataType::Time32(_) | DataType::Time64(_)) => field_time_precision(target_field)
            .or_else(|| time_precision_for_data_type(dt))
            .map(|p| format!("time({p})")),
        _ => None,
    };
    if let Some(type_str) = type_str {
        let udf = ScalarUDF::from(VariantGet::new(ctx.is_try, Arc::clone(&ctx.timezone_arc)));
        let (path_sv, type_sv) = (
            ScalarValue::Utf8(Some("$".into())),
            ScalarValue::Utf8(Some(type_str)),
        );
        let arg_fields = vec![
            Arc::new(Field::new("variant", array.data_type().clone(), true)),
            Arc::new(Field::new("path", DataType::Utf8, false)),
            Arc::new(Field::new("type", DataType::Utf8, false)),
        ];
        let ret_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None, Some(&path_sv), Some(&type_sv)],
        })?;
        let out = udf
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(Arc::clone(array)),
                    ColumnarValue::Scalar(path_sv),
                    ColumnarValue::Scalar(type_sv),
                ],
                arg_fields,
                number_rows: array.len(),
                return_field: ret_field,
                config_options: Arc::clone(&ctx.config_options),
            })?
            .to_array(array.len())?;
        return if out.data_type() != target_field.data_type()
            && matches!(
                (out.data_type(), target_field.data_type()),
                (DataType::Timestamp(u1, Some(_)), DataType::Timestamp(u2, Some(_))) if u1 == u2
            ) {
            relabel_array(&out, target_field.data_type())
        } else {
            Ok(out)
        };
    }
    let mut opts = GetOptions::new().with_as_type(Some(Arc::new(target_field.clone())));
    opts.cast_options.safe = ctx.is_try;
    Ok(variant_get(array, opts)?)
}

// ---------------------------------------------------------------------------
// High-performance `* -> Utf8 | LargeUtf8 | Utf8View` (stack-buffer fast path + inline ArrayFormatter)
// ---------------------------------------------------------------------------

trait StringOutputSink {
    fn append_null(&mut self);
    fn append_str(&mut self, s: &str);
    fn finish_array(self) -> ArrayRef;
}

impl<O: OffsetSizeTrait> StringOutputSink for GenericStringBuilder<O> {
    #[inline]
    fn append_null(&mut self) {
        self.append_null();
    }
    #[inline]
    fn append_str(&mut self, s: &str) {
        self.append_value(s);
    }
    fn finish_array(mut self) -> ArrayRef {
        Arc::new(GenericStringBuilder::finish(&mut self))
    }
}

impl StringOutputSink for StringViewBuilder {
    #[inline]
    fn append_null(&mut self) {
        self.append_null();
    }
    #[inline]
    fn append_str(&mut self, s: &str) {
        self.append_value(s);
    }
    fn finish_array(mut self) -> ArrayRef {
        Arc::new(StringViewBuilder::finish(&mut self))
    }
}

fn format_fast_into<S: StringOutputSink>(
    array: &ArrayRef,
    spark_tz: &SparkTimeZone,
    mut sink: S,
) -> Result<Option<ArrayRef>> {
    let mut buf = String::with_capacity(40);
    match array.data_type() {
        DataType::Float16 => {
            let prim = array
                .as_primitive_opt::<Float16Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Float16Array"))?;
            for i in 0..prim.len() {
                if prim.is_null(i) {
                    sink.append_null();
                } else {
                    sink.append_str(&spark_f32_to_string(prim.value(i).to_f32()));
                }
            }
            Ok(Some(sink.finish_array()))
        }
        DataType::Float32 => {
            let prim = array
                .as_primitive_opt::<Float32Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Float32Array"))?;
            for i in 0..prim.len() {
                if prim.is_null(i) {
                    sink.append_null();
                } else {
                    sink.append_str(&spark_f32_to_string(prim.value(i)));
                }
            }
            Ok(Some(sink.finish_array()))
        }
        DataType::Float64 => {
            let prim = array
                .as_primitive_opt::<Float64Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Float64Array"))?;
            for i in 0..prim.len() {
                if prim.is_null(i) {
                    sink.append_null();
                } else {
                    sink.append_str(&spark_f64_to_string(prim.value(i)));
                }
            }
            Ok(Some(sink.finish_array()))
        }
        DataType::Timestamp(_, tz_opt) => {
            let tz = tz_opt.is_some().then_some(spark_tz);
            let mut span: Option<UtcSpan> = None;
            with_timestamp_array!(array, |T, prim| {
                for i in 0..prim.len() {
                    if prim.is_null(i) {
                        sink.append_null();
                    } else {
                        buf.clear();
                        write_iso_timestamp_with_span(
                            &mut buf,
                            prim.value(i),
                            <T as ArrowTimestampType>::UNIT,
                            tz,
                            &mut span,
                        )
                        .map_err(|e| exec_datafusion_err!("{e}"))?;
                        sink.append_str(&buf);
                    }
                }
                Ok::<(), datafusion_common::DataFusionError>(())
            })?;
            Ok(Some(sink.finish_array()))
        }
        DataType::Date32 => {
            let prim = array
                .as_primitive_opt::<Date32Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Date32Array"))?;
            for i in 0..prim.len() {
                if prim.is_null(i) {
                    sink.append_null();
                } else {
                    buf.clear();
                    let (y, m, d) = civil_from_days(i64::from(prim.value(i)));
                    let _ = write_iso_date(&mut buf, y, m, d);
                    sink.append_str(&buf);
                }
            }
            Ok(Some(sink.finish_array()))
        }
        DataType::Date64 => {
            let prim = array
                .as_primitive_opt::<Date64Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Date64Array"))?;
            for i in 0..prim.len() {
                if prim.is_null(i) {
                    sink.append_null();
                } else {
                    buf.clear();
                    let (y, m, d) = civil_from_days(prim.value(i).div_euclid(MILLIS_PER_DAY));
                    let _ = write_iso_date(&mut buf, y, m, d);
                    sink.append_str(&buf);
                }
            }
            Ok(Some(sink.finish_array()))
        }
        DataType::Time32(_) | DataType::Time64(_) => {
            with_time_array!(array, |_T, prim, unit| {
                for i in 0..prim.len() {
                    if prim.is_null(i) {
                        sink.append_null();
                    } else {
                        buf.clear();
                        write_iso_time(&mut buf, time_tick_i64(prim.value(i)), unit)
                            .map_err(|e| exec_datafusion_err!("{e}"))?;
                        sink.append_str(&buf);
                    }
                }
                Ok::<(), datafusion_common::DataFusionError>(())
            })?;
            Ok(Some(sink.finish_array()))
        }
        _ => Ok(None),
    }
}

fn format_via_array_formatter<S: StringOutputSink>(
    array: &ArrayRef,
    source_field: &Field,
    timezone: &str,
    mut sink: S,
) -> Result<ArrayRef> {
    let options = FormatOptions::default()
        .with_null("null")
        .with_timezone(Some(timezone))
        .with_field(Some(source_field));
    let formatter = ArrayFormatter::try_new(array.as_ref(), &options)?;
    let nulls = array.logical_nulls();
    let mut buf = String::with_capacity(32);
    for i in 0..array.len() {
        if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
            sink.append_null();
        } else {
            buf.clear();
            formatter.value(i).write(&mut buf)?;
            sink.append_str(&buf);
        }
    }
    Ok(sink.finish_array())
}

fn format_into_sink<S: StringOutputSink>(
    array: &ArrayRef,
    source_field: &Field,
    ctx: &SparkCastContext,
    make_sink: impl Fn() -> S,
) -> Result<ArrayRef> {
    if let Some(fast) = format_fast_into(array, &ctx.spark_tz, make_sink())? {
        return Ok(fast);
    }
    format_via_array_formatter(array, source_field, ctx.timezone_arc.as_ref(), make_sink())
}

fn convert_to_string_leaf(
    array: &ArrayRef,
    source_field: &Field,
    tgt_dt: &DataType,
    ctx: &SparkCastContext,
) -> Result<ArrayRef> {
    let opts = ctx.cast_options();
    match array.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            return Ok(arrow::compute::cast(array.as_ref(), tgt_dt)?);
        }
        DataType::FixedSizeBinary(_) => {
            let bin = arrow::compute::cast(array.as_ref(), &DataType::Binary)?;
            return Ok(cast_with_options(bin.as_ref(), tgt_dt, &opts)?);
        }
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            return Ok(cast_with_options(array.as_ref(), tgt_dt, &opts)?);
        }
        _ => {}
    }

    let est_width = match array.data_type() {
        DataType::Timestamp(_, _) => 26,
        DataType::Date32 | DataType::Date64 => 10,
        DataType::Time32(_) | DataType::Time64(_) => 15,
        _ => 16,
    };
    let cap_bytes = array.len().saturating_mul(est_width);

    match tgt_dt {
        DataType::Utf8 => format_into_sink(array, source_field, ctx, || {
            GenericStringBuilder::<i32>::with_capacity(array.len(), cap_bytes)
        }),
        DataType::LargeUtf8 => format_into_sink(array, source_field, ctx, || {
            GenericStringBuilder::<i64>::with_capacity(array.len(), cap_bytes)
        }),
        DataType::Utf8View => format_into_sink(array, source_field, ctx, || {
            StringViewBuilder::with_capacity(array.len())
        }),
        _ => cast_mismatch(array.data_type(), tgt_dt),
    }
}

// ---------------------------------------------------------------------------
// Stateless direct temporal & interval leaf conversion kernels
// ---------------------------------------------------------------------------

fn cast_time_array_to_timestamp(
    array: &ArrayRef,
    target_unit: TimeUnit,
    is_ltz: bool,
    tz: SparkTimeZone,
    days: i32,
    is_try: bool,
) -> Result<ArrayRef> {
    let day_micros = i128::from(days) * i128::from(MICROS_PER_DAY);
    let out_tz = is_ltz.then(|| Arc::from("UTC"));
    with_time_array!(array, |_T, arr, unit| {
        let scale_to_ns = i128::from(NANOS_PER_SECOND / ticks_per_second(unit));
        let convert = |raw: i128| -> Option<i64> {
            let ns = raw.checked_mul(scale_to_ns)?;
            let local_us = day_micros + ns.div_euclid(1_000);
            let sub_ns = ns.rem_euclid(1_000);
            let base_us = if is_ltz {
                i128::from(tz.local_to_utc_micros_i128(local_us)?)
            } else {
                local_us
            };
            let ticks = match target_unit {
                TimeUnit::Second => base_us.div_euclid(1_000_000),
                TimeUnit::Millisecond => base_us.div_euclid(1_000),
                TimeUnit::Microsecond => base_us,
                TimeUnit::Nanosecond => base_us.checked_mul(1_000)?.checked_add(sub_ns)?,
            };
            i64::try_from(ticks).ok()
        };
        with_timestamp_unit!(target_unit, |Out| {
            let out = if is_try {
                arr.unary_opt::<_, Out>(|raw| convert(i128::from(raw)))
            } else {
                arr.try_unary::<_, Out, _>(|raw| {
                    convert(i128::from(raw)).ok_or_else(|| {
                        exec_datafusion_err!(
                            "[DATETIME_OVERFLOW] Overflow converting TIME to TIMESTAMP({target_unit:?})"
                        )
                    })
                })?
            };
            Ok(Arc::new(out.with_timezone_opt(out_tz)) as ArrayRef)
        })
    })
}

fn cast_string_array_to_date32(array: &ArrayRef, ctx: &SparkCastContext) -> Result<ArrayRef> {
    let acc = StringArgAccessor::try_from_array(array)?;
    let safe = ctx.null_on_error();
    let mut special_now: Option<i64> = None;
    let out: Date32Array = (0..acc.len())
        .map(|i| {
            let Some(s) = acc.value_at(i) else {
                return Ok(None);
            };
            if ctx.allow_special && parse_special_datetime(s).is_some() {
                let now_us = *special_now.get_or_insert_with(|| ctx.effective_now_micros());
                if let Some(days) = evaluate_special_date(s, &ctx.spark_tz, now_us) {
                    return Ok(Some(days));
                }
            }
            if let Some(days) = parse_date_string(s) {
                return Ok(Some(days));
            }
            if safe {
                return Ok(None);
            }
            let sql_value = s.replace('\\', "\\\\").replace('\'', "\\'");
            exec_err!(
                "[CAST_INVALID_INPUT] The value '{sql_value}' of the type \"STRING\" cannot be cast to \"DATE\" because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead."
            )
        })
        .collect::<Result<_>>()?;
    Ok(Arc::new(out))
}

fn cast_string_array_to_timestamp(
    array: &ArrayRef,
    target_unit: TimeUnit,
    is_ltz: bool,
    ctx: &SparkCastContext,
) -> Result<ArrayRef> {
    let acc = StringArgAccessor::try_from_array(array)?;
    let safe = ctx.null_on_error();
    let now_us = ctx.effective_now_micros();
    let parse_opts = TimestampParseOptions {
        allow_tz_for_ntz: true,
        allow_just_time: true,
        just_time_date_days: ctx.current_date_days,
        now_utc_micros: Some(now_us),
    };
    let mut cache = TimestampParseCache::default();
    let target_label = if is_ltz { "TIMESTAMP" } else { "TIMESTAMP_NTZ" };
    let mut builder = PrimitiveBuilder::<Int64Type>::with_capacity(acc.len());
    for i in 0..acc.len() {
        let Some(s) = acc.value_at(i) else {
            builder.append_null();
            continue;
        };
        if ctx.allow_special && parse_special_datetime(s).is_some() {
            match evaluate_special_timestamp(s, &ctx.spark_tz, now_us, is_ltz, target_unit) {
                Some(v) => builder.append_value(v),
                None if safe => builder.append_null(),
                None => {
                    return exec_err!(
                        "[DATETIME_OVERFLOW] Timestamp overflow converting '{s}' to {target_unit:?}"
                    );
                }
            }
            continue;
        }
        match parse_iso_timestamp_ticks_with_cache(
            s,
            target_unit,
            is_ltz,
            &ctx.spark_tz,
            parse_opts,
            &mut cache,
        ) {
            Ok(v) => builder.append_value(v),
            Err(_) if safe => builder.append_null(),
            Err(_) => {
                let sql_value = s.replace('\\', "\\\\").replace('\'', "\\'");
                return exec_err!(
                    "[CAST_INVALID_INPUT] The value '{sql_value}' of the type \"STRING\" cannot be cast to \"{target_label}\" because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead."
                );
            }
        }
    }
    let tz_label = is_ltz.then(|| Arc::from("UTC"));
    let (_, values, nulls) = builder.finish().into_parts();
    Ok(finish_timestamp_array(values, nulls, target_unit, tz_label))
}

pub(crate) fn cast_date_array_to_timestamp_with_tz(
    array: &ArrayRef,
    target_unit: TimeUnit,
    is_ltz: bool,
    spark_tz: SparkTimeZone,
    null_on_overflow: bool,
) -> Result<ArrayRef> {
    let out_tz = is_ltz.then(|| Arc::from("UTC"));
    let span = std::cell::Cell::new(None::<LocalSafeSpan>);
    let convert_days = |days_i64: i64| -> Option<i64> {
        if is_ltz {
            let days = i32::try_from(days_i64).ok()?;
            let mut s = span.get();
            let res = spark_tz.days_to_utc_ticks_with_span(days, target_unit, &mut s);
            span.set(s);
            res
        } else {
            days_i64.checked_mul(ticks_per_day(target_unit))
        }
    };

    with_timestamp_unit!(target_unit, |Out| {
        let out: PrimitiveArray<Out> = match array.data_type() {
            DataType::Date32 => {
                let d32 = array
                    .as_primitive_opt::<Date32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date32Array"))?;
                if null_on_overflow {
                    d32.unary_opt(|d| convert_days(i64::from(d)))
                } else {
                    d32.try_unary(|d| {
                        convert_days(i64::from(d)).ok_or_else(|| {
                            exec_datafusion_err!(
                                "[DATETIME_OVERFLOW] Date {d} overflows Timestamp({target_unit:?})"
                            )
                        })
                    })?
                }
            }
            DataType::Date64 => {
                let d64 = array
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64Array"))?;
                if null_on_overflow {
                    d64.unary_opt(|ms| convert_days(ms.div_euclid(MILLIS_PER_DAY)))
                } else {
                    d64.try_unary(|ms| {
                        convert_days(ms.div_euclid(MILLIS_PER_DAY)).ok_or_else(|| {
                            exec_datafusion_err!(
                                "[DATETIME_OVERFLOW] Date64 overflows Timestamp({target_unit:?})"
                            )
                        })
                    })?
                }
            }
            other => return cast_mismatch(other, &DataType::Timestamp(target_unit, out_tz)),
        };
        Ok(Arc::new(out.with_timezone_opt(out_tz)) as ArrayRef)
    })
}

pub(crate) fn cast_date64_array_to_date32(
    array: &ArrayRef,
    null_on_overflow: bool,
) -> Result<ArrayRef> {
    let d64 = array
        .as_primitive_opt::<Date64Type>()
        .ok_or_else(|| exec_datafusion_err!("expected Date64Array"))?;
    let out: Date32Array = if null_on_overflow {
        d64.unary_opt(|ms| i32::try_from(ms.div_euclid(MILLIS_PER_DAY)).ok())
    } else {
        d64.try_unary(|ms| {
            i32::try_from(ms.div_euclid(MILLIS_PER_DAY))
                .map_err(|_| exec_datafusion_err!("[DATETIME_OVERFLOW] date out of range"))
        })?
    };
    Ok(Arc::new(out))
}

pub(crate) fn cast_timestamp_array_to_date32_with_tz(
    array: &ArrayRef,
    spark_tz: SparkTimeZone,
    null_on_overflow: bool,
) -> Result<ArrayRef> {
    let is_ltz = matches!(array.data_type(), DataType::Timestamp(_, Some(_)));
    let span = std::cell::Cell::new(None::<UtcSpan>);
    let out: Date32Array = with_timestamp_array!(array, |T, prim| {
        let unit = <T as ArrowTimestampType>::UNIT;
        let tpd = ticks_per_day(unit);
        let to_days = |ticks: i64| -> Option<i32> {
            if is_ltz {
                let mut s = span.get();
                let res = spark_tz.utc_ticks_to_days_with_span(ticks, unit, &mut s);
                span.set(s);
                res
            } else {
                i32::try_from(ticks.div_euclid(tpd)).ok()
            }
        };
        if null_on_overflow {
            Ok(prim.unary_opt::<_, Date32Type>(to_days))
        } else {
            prim.try_unary::<_, Date32Type, _>(|v| {
                to_days(v)
                    .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] date out of range"))
            })
        }
    })?;
    Ok(Arc::new(out))
}

fn cast_to_time_array(
    array: &ArrayRef,
    target_field: &Field,
    ctx: &SparkCastContext,
) -> Result<ArrayRef> {
    let precision = field_time_precision(target_field)
        .or_else(|| time_precision_for_data_type(target_field.data_type()))
        .unwrap_or(6);
    let values: Vec<Option<i64>> = match array.data_type() {
        dt if dt.is_string() => {
            let safe = ctx.null_on_error();
            let acc = StringArgAccessor::try_from_array(array)?;
            (0..acc.len())
                .map(|i| match acc.value_at(i) {
                    None => Ok(None),
                    Some(s) => match parse_time_nanoseconds(s) {
                        Some(ns) => Ok(Some(ns)),
                        None if safe => Ok(None),
                        None => exec_err!(
                            "[CAST_INVALID_INPUT] The value '{s}' of the type \"STRING\" cannot be cast to \"TIME({precision})\" because it is malformed."
                        ),
                    },
                })
                .collect::<Result<_>>()?
        }
        DataType::Time32(_) | DataType::Time64(_) => with_time_array!(array, |_T, a, unit| {
            let scale = NANOS_PER_SECOND / ticks_per_second(unit);
            Ok((0..a.len())
                .map(|i| {
                    (!a.is_null(i)).then(|| {
                        truncate_nanos(time_tick_i64(a.value(i)).saturating_mul(scale), precision)
                    })
                })
                .collect())
        })?,
        DataType::Timestamp(_, tz_opt) => {
            let tz = tz_opt.is_some().then_some(&ctx.spark_tz);
            let mut span = None;
            with_timestamp_array!(array, |T, a| {
                Ok((0..a.len())
                    .map(|i| {
                        (!a.is_null(i)).then(|| {
                            timestamp_ticks_to_tod_nanos(
                                a.value(i),
                                <T as ArrowTimestampType>::UNIT,
                                tz,
                                &mut span,
                            )
                        })
                    })
                    .collect())
            })?
        }
        other => return cast_mismatch(other, target_field.data_type()),
    };
    let out = finish_time_array_from_nanos(values, precision)?;
    if out.data_type() != target_field.data_type() {
        Ok(arrow::compute::cast(
            out.as_ref(),
            target_field.data_type(),
        )?)
    } else {
        Ok(out)
    }
}

fn truncate_interval_array(array: &ArrayRef, target_field: &Field) -> Result<ArrayRef> {
    match array.data_type() {
        DataType::Duration(_) => {
            let mul = day_time_end_field_multiplier(target_field);
            if mul <= 1 {
                return Ok(Arc::clone(array));
            }
            let raw = arrow::compute::cast(array.as_ref(), &DataType::Int64)?;
            let prim = raw
                .as_primitive_opt::<Int64Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Int64Array"))?;
            let truncated: ArrayRef = Arc::new(prim.unary::<_, Int64Type>(|v| (v / mul) * mul));
            Ok(arrow::compute::cast(
                truncated.as_ref(),
                target_field.data_type(),
            )?)
        }
        DataType::Interval(IntervalUnit::YearMonth) => {
            let ym = array
                .as_primitive_opt::<arrow::datatypes::IntervalYearMonthType>()
                .ok_or_else(|| exec_datafusion_err!("expected IntervalYearMonthArray"))?;
            let truncated: IntervalYearMonthArray = ym.unary(|m| (m / 12) * 12);
            Ok(Arc::new(truncated))
        }
        _ => Ok(Arc::clone(array)),
    }
}

fn round_half_up_to_i64(q: i256, r: i256, den: i256) -> Option<i64> {
    let rounded = match r.cmp(&i256::ZERO) {
        std::cmp::Ordering::Greater => {
            if r >= den.sub_checked(r).ok()? {
                q.add_checked(i256::ONE).ok()?
            } else {
                q
            }
        }
        std::cmp::Ordering::Less => {
            let abs_r = i256::ZERO.sub_checked(r).ok()?;
            if abs_r >= den.sub_checked(abs_r).ok()? {
                q.sub_checked(i256::ONE).ok()?
            } else {
                q
            }
        }
        std::cmp::Ordering::Equal => q,
    };
    rounded.to_i128().and_then(|v| i64::try_from(v).ok())
}

fn decimal_to_duration_ticks(raw: i256, scale: i8, mul: i64) -> Option<i64> {
    if mul <= 0 {
        return None;
    }
    if raw == i256::ZERO {
        return Some(0);
    }
    let mut mul_rem = i128::from(mul);
    let mut mul_pow10: i32 = 0;
    while mul_rem % 10 == 0 {
        mul_rem /= 10;
        mul_pow10 += 1;
    }
    let net_exp = mul_pow10 - i32::from(scale);
    let mul_w = i256::from_i128(mul_rem);
    let ten = i256::from_i128(10);
    if net_exp >= 0 {
        let pow10 = ten.pow_checked(net_exp as u32).ok()?;
        let scaled = raw.mul_checked(mul_w).ok()?.mul_checked(pow10).ok()?;
        return scaled.to_i128().and_then(|v| i64::try_from(v).ok());
    }
    let div_exp = net_exp.unsigned_abs();
    if div_exp <= 76
        && let Ok(prod) = raw.mul_checked(mul_w)
        && let Ok(den) = ten.pow_checked(div_exp)
    {
        let (q, r) = prod.div_rem_checked(den).ok()?;
        return round_half_up_to_i64(q, r, den);
    }
    if div_exp >= 80 {
        return Some(0);
    }
    if div_exp < 4 {
        return None;
    }
    let high_exp = div_exp.saturating_sub(73).max(4);
    let low_exp = div_exp - high_exp;
    let d_low = ten.pow_checked(low_exp).ok()?;
    let d_high = ten.pow_checked(high_exp).ok()?;
    let (q0, r0) = raw.div_rem_checked(d_low).ok()?;
    let p0 = q0.mul_checked(mul_w).ok()?;
    let (q1, r1) = p0.div_rem_checked(d_high).ok()?;
    let (q_r0, _rem_r0) = r0.mul_checked(mul_w).ok()?.div_rem_checked(d_low).ok()?;
    let (q2, r2) = r1.add_checked(q_r0).ok()?.div_rem_checked(d_high).ok()?;
    let q = q1.add_checked(q2).ok()?;
    round_half_up_to_i64(q, r2, d_high)
}

fn scale_decimal_to_i64<D: DecimalType>(
    array: &ArrayRef,
    mul: i64,
    safe: bool,
    to_i256: impl Fn(D::Native) -> i256,
) -> Result<ArrayRef> {
    let dec = array
        .as_primitive_opt::<D>()
        .ok_or_else(|| exec_datafusion_err!("expected {} array", array.data_type()))?;
    let scale = dec.scale();
    let out: PrimitiveArray<Int64Type> = if safe {
        dec.unary_opt(|raw| decimal_to_duration_ticks(to_i256(raw), scale, mul))
    } else {
        dec.try_unary(|raw| {
            decimal_to_duration_ticks(to_i256(raw), scale, mul).ok_or_else(|| {
                exec_datafusion_err!("[ARITHMETIC_OVERFLOW] overflow casting numeric to duration")
            })
        })?
    };
    Ok(Arc::new(out))
}

fn cast_leaf_with_error_class(
    array: &ArrayRef,
    tgt_dt: &DataType,
    opts: &CastOptions<'_>,
) -> Result<ArrayRef> {
    cast_with_options_euclid(array, tgt_dt, opts).map_err(|e| {
        if !opts.safe
            && array.data_type().is_string()
            && (tgt_dt.is_numeric() || matches!(tgt_dt, DataType::Boolean))
        {
            exec_datafusion_err!("[CAST_INVALID_INPUT] {e}")
        } else if !opts.safe && array.data_type().is_numeric() && tgt_dt.is_numeric() {
            exec_datafusion_err!("[CAST_OVERFLOW] {e}")
        } else {
            e
        }
    })
}

fn convert_leaf(
    raw_array: &ArrayRef,
    source_field: &Field,
    target_field: &Field,
    active: Option<&NullBuffer>,
    ctx: &SparkCastContext,
) -> Result<ArrayRef> {
    let (src_dt, tgt_dt) = (raw_array.data_type(), target_field.data_type());
    if src_dt == tgt_dt
        && !needs_time_precision_truncation(source_field, target_field)
        && !needs_interval_field_truncation(source_field, target_field)
    {
        return Ok(Arc::clone(raw_array));
    }
    if src_dt == &DataType::Null || raw_array.null_count() == raw_array.len() {
        return Ok(new_null_array(tgt_dt, raw_array.len()));
    }
    if src_dt == tgt_dt && needs_interval_field_truncation(source_field, target_field) {
        return truncate_interval_array(raw_array, target_field);
    }

    // Fast masked Timestamp -> Timestamp path directly in `record_batch.rs` (preserves active mask).
    if matches!(
        (src_dt, tgt_dt),
        (DataType::Timestamp(_, _), DataType::Timestamp(_, _))
    ) {
        return cast_timestamp_array_tz_and_unit_masked(
            raw_array,
            tgt_dt,
            ctx.spark_tz,
            ctx.is_try,
            active,
        );
    }

    let array = &mask_inactive_with_nullif(raw_array, active)?;
    let opts = ctx.cast_options();
    let interval_opts = CastOptions {
        safe: ctx.is_try,
        ..Default::default()
    };

    match tgt_dt {
        DataType::Date32 => match src_dt {
            DataType::Int32 => Ok(cast_with_options(array.as_ref(), &DataType::Date32, &opts)?),
            DataType::Int8 | DataType::Int16 | DataType::UInt8 | DataType::UInt16 => {
                let days = cast_with_options(array.as_ref(), &DataType::Int32, &opts)?;
                Ok(cast_with_options(days.as_ref(), &DataType::Date32, &opts)?)
            }
            DataType::Date32 => Ok(Arc::clone(array)),
            DataType::Date64 => cast_date64_array_to_date32(array, ctx.is_try),
            DataType::Timestamp(_, _) => {
                cast_timestamp_array_to_date32_with_tz(array, ctx.spark_tz, ctx.is_try)
            }
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                cast_string_array_to_date32(array, ctx)
            }
            _ => cast_mismatch(src_dt, tgt_dt),
        },
        DataType::Date64 => {
            let d32_arr = convert_leaf(
                array,
                source_field,
                &Field::new(target_field.name(), DataType::Date32, true),
                None,
                ctx,
            )?;
            let d32 = d32_arr
                .as_primitive_opt::<Date32Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Date32 array"))?;
            Ok(Arc::new(
                d32.unary::<_, Date64Type>(|d| i64::from(d) * MILLIS_PER_DAY),
            ))
        }
        DataType::Timestamp(target_unit, target_tz) => {
            let is_ltz = target_tz.is_some();
            let out = match src_dt {
                DataType::Boolean => {
                    if !is_ltz || ctx.ansi_mode || ctx.is_try {
                        return cast_mismatch(src_dt, tgt_dt);
                    }
                    let b = array
                        .as_boolean_opt()
                        .ok_or_else(|| exec_datafusion_err!("expected BooleanArray"))?;
                    let true_tick = match target_unit {
                        TimeUnit::Second | TimeUnit::Millisecond => 0,
                        TimeUnit::Microsecond => 1,
                        TimeUnit::Nanosecond => 1_000,
                    };
                    let vals: ScalarBuffer<i64> = (0..b.len())
                        .map(|i| {
                            if b.is_valid(i) && b.value(i) {
                                true_tick
                            } else {
                                0
                            }
                        })
                        .collect();
                    finish_timestamp_array(
                        vals,
                        b.nulls().cloned(),
                        *target_unit,
                        target_tz.clone(),
                    )
                }
                DataType::Time32(_) | DataType::Time64(_) => cast_time_array_to_timestamp(
                    array,
                    *target_unit,
                    is_ltz,
                    ctx.spark_tz,
                    ctx.effective_current_date_days(),
                    ctx.is_try,
                )?,
                DataType::Date32 | DataType::Date64 => cast_date_array_to_timestamp_with_tz(
                    array,
                    *target_unit,
                    is_ltz,
                    ctx.spark_tz,
                    ctx.is_try,
                )?,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                    cast_string_array_to_timestamp(array, *target_unit, is_ltz, ctx)?
                }
                dt if dt.is_numeric() && is_ltz => {
                    let mode = if ctx.is_try {
                        NumericTimestampMode::TryCast
                    } else if ctx.ansi_mode {
                        NumericTimestampMode::Ansi
                    } else {
                        NumericTimestampMode::Legacy
                    };
                    timestamp_from_seconds(array, *target_unit, is_ltz, mode)?
                }
                _ => return cast_mismatch(src_dt, tgt_dt),
            };
            if out.data_type() != tgt_dt {
                relabel_array(&out, tgt_dt)
            } else {
                Ok(out)
            }
        }
        DataType::Time32(_) | DataType::Time64(_) => cast_to_time_array(array, target_field, ctx),
        DataType::Interval(IntervalUnit::YearMonth) if src_dt.is_string() => ctx.invoke(
            YearMonthInterval::new(field_spark_interval_metadata(target_field)?, ctx.is_try),
            array,
        ),
        DataType::Interval(IntervalUnit::YearMonth) if src_dt.is_integer() => {
            let months = cast_leaf_with_error_class(array, &DataType::Int32, &interval_opts)?;
            let p = months
                .as_primitive_opt::<Int32Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Int32Array"))?;
            let mul = if matches!(
                field_spark_interval_metadata(target_field)?,
                Some(SparkIntervalMetadata::YearMonth {
                    end_field: YearMonthIntervalField::Year,
                    ..
                })
            ) {
                12_i32
            } else {
                1_i32
            };
            let scaled: PrimitiveArray<Int32Type> = if mul == 1 {
                p.clone()
            } else if interval_opts.safe {
                p.unary_opt::<_, Int32Type>(|v| v.checked_mul(mul))
            } else {
                p.try_unary::<_, Int32Type, _>(|v| {
                    v.checked_mul(mul).ok_or_else(|| {
                        exec_datafusion_err!(
                            "[ARITHMETIC_OVERFLOW] overflow casting numeric to year-month interval"
                        )
                    })
                })?
            };
            Ok(Arc::new(IntervalYearMonthArray::new(
                scaled.values().clone(),
                scaled.nulls().cloned(),
            )))
        }
        DataType::Duration(TimeUnit::Microsecond) if src_dt.is_string() => ctx.invoke(
            DayTimeInterval::new(field_spark_interval_metadata(target_field)?, ctx.is_try),
            array,
        ),
        DataType::Interval(IntervalUnit::MonthDayNano) if src_dt.is_string() => ctx.invoke(
            CalendarInterval::new(
                field_spark_interval_metadata(target_field)?,
                ctx.null_on_error(),
            ),
            array,
        ),
        DataType::Duration(_) if matches!(src_dt, DataType::Duration(_)) => {
            let casted = cast_with_options_euclid(array, tgt_dt, &opts)?;
            if needs_interval_field_truncation(source_field, target_field) {
                truncate_interval_array(&casted, target_field)
            } else {
                Ok(casted)
            }
        }
        DataType::Duration(_) if src_dt.is_numeric() => {
            let mul = day_time_end_field_multiplier(target_field);
            let scaled: ArrayRef = match src_dt {
                DataType::Decimal32(..) => {
                    scale_decimal_to_i64::<Decimal32Type>(array, mul, interval_opts.safe, |v| {
                        i256::from_i128(i128::from(v))
                    })?
                }
                DataType::Decimal64(..) => {
                    scale_decimal_to_i64::<Decimal64Type>(array, mul, interval_opts.safe, |v| {
                        i256::from_i128(i128::from(v))
                    })?
                }
                DataType::Decimal128(..) => scale_decimal_to_i64::<Decimal128Type>(
                    array,
                    mul,
                    interval_opts.safe,
                    i256::from_i128,
                )?,
                DataType::Decimal256(..) => scale_decimal_to_i64::<Decimal256Type>(
                    array,
                    mul,
                    interval_opts.safe,
                    std::convert::identity,
                )?,
                dt if dt.is_floating() => {
                    let f = cast_with_options(array.as_ref(), &DataType::Float64, &interval_opts)?;
                    let p = f
                        .as_primitive_opt::<Float64Type>()
                        .ok_or_else(|| exec_datafusion_err!("expected Float64Array"))?;
                    let convert = |v: f64| -> Option<i64> {
                        let s = v * (mul as f64);
                        (s.is_finite()
                            && (-9223372036854775808.0..9223372036854775808.0).contains(&s))
                        .then_some(s as i64)
                    };
                    Arc::new(if interval_opts.safe {
                        p.unary_opt::<_, Int64Type>(convert)
                    } else {
                        p.try_unary::<_, Int64Type, _>(|v| {
                            convert(v).ok_or_else(|| {
                                exec_datafusion_err!(
                                    "[ARITHMETIC_OVERFLOW] overflow casting numeric to duration"
                                )
                            })
                        })?
                    })
                }
                _ => {
                    let i = cast_leaf_with_error_class(array, &DataType::Int64, &interval_opts)?;
                    let p = i
                        .as_primitive_opt::<Int64Type>()
                        .ok_or_else(|| exec_datafusion_err!("expected Int64Array"))?;
                    Arc::new(if interval_opts.safe {
                        p.unary_opt::<_, Int64Type>(|v| v.checked_mul(mul))
                    } else {
                        p.try_unary::<_, Int64Type, _>(|v| {
                            v.checked_mul(mul).ok_or_else(|| {
                                exec_datafusion_err!(
                                    "[ARITHMETIC_OVERFLOW] overflow casting numeric to duration"
                                )
                            })
                        })?
                    })
                }
            };
            Ok(cast_with_options(scaled.as_ref(), tgt_dt, &interval_opts)?)
        }
        DataType::Boolean => match src_dt {
            DataType::Timestamp(_, Some(_)) if !ctx.ansi_mode && !ctx.is_try => {
                with_timestamp_array!(array, |_T, prim| {
                    let out: BooleanArray = (0..prim.len())
                        .map(|i| prim.is_valid(i).then(|| prim.value(i) != 0))
                        .collect();
                    Ok(Arc::new(out) as ArrayRef)
                })
            }
            DataType::Date32 | DataType::Date64 if !ctx.ansi_mode && !ctx.is_try => {
                Ok(new_null_array(&DataType::Boolean, array.len()))
            }
            DataType::Timestamp(_, _)
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Duration(_)
            | DataType::Interval(_) => cast_mismatch(src_dt, tgt_dt),
            _ => cast_leaf_with_error_class(array, tgt_dt, &opts),
        },
        _ if tgt_dt.is_numeric() => match (src_dt, tgt_dt) {
            (DataType::Timestamp(_, Some(_)), _) => {
                eval_temporal_to_numeric_array(array, tgt_dt, ctx.null_on_error(), false)
            }
            (DataType::Timestamp(_, None), _) => cast_mismatch(src_dt, tgt_dt),
            (DataType::Time32(_) | DataType::Time64(_), _)
                if tgt_dt.is_integer() || tgt_dt.is_decimal() =>
            {
                eval_temporal_to_numeric_array(array, tgt_dt, ctx.null_on_error(), true)
            }
            (DataType::Time32(_) | DataType::Time64(_), _) => cast_mismatch(src_dt, tgt_dt),
            (DataType::Duration(unit), _) => {
                let qualifier = field_spark_interval_metadata(source_field)?;
                let div = day_time_end_field_multiplier(source_field);
                let raw = cast_with_options(array.as_ref(), &DataType::Int64, &interval_opts)?;
                let p = raw
                    .as_primitive_opt::<Int64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Int64Array"))?;
                if tgt_dt.is_integer() {
                    let scaled: ArrayRef = Arc::new(p.unary::<_, Int64Type>(|v| v / div));
                    cast_leaf_with_error_class(&scaled, tgt_dt, &interval_opts)
                } else if tgt_dt.is_decimal() {
                    let dec128: Decimal128Array = if matches!(
                        qualifier,
                        Some(SparkIntervalMetadata::DayTime {
                            end_field: DayTimeIntervalField::Day
                                | DayTimeIntervalField::Hour
                                | DayTimeIntervalField::Minute,
                            ..
                        })
                    ) {
                        p.unary::<_, Decimal128Type>(|v| i128::from(v / div))
                            .with_precision_and_scale(20, 0)?
                    } else {
                        let src_scale: i8 = match unit {
                            TimeUnit::Second => 0,
                            TimeUnit::Millisecond => 3,
                            TimeUnit::Microsecond => 6,
                            TimeUnit::Nanosecond => 9,
                        };
                        p.unary::<_, Decimal128Type>(i128::from)
                            .with_precision_and_scale(20, src_scale)?
                    };
                    let dec_ref: ArrayRef = Arc::new(dec128);
                    cast_leaf_with_error_class(&dec_ref, tgt_dt, &interval_opts)
                } else {
                    let scaled: ArrayRef =
                        Arc::new(p.unary::<_, Float64Type>(|v| (v as f64) / (div as f64)));
                    cast_leaf_with_error_class(&scaled, tgt_dt, &interval_opts)
                }
            }
            (DataType::Interval(IntervalUnit::YearMonth), _) if tgt_dt.is_integer() => {
                let months = ctx.invoke(YearMonthIntervalMonths::new(), array)?;
                let scaled: ArrayRef = if matches!(
                    field_spark_interval_metadata(source_field)?,
                    Some(SparkIntervalMetadata::YearMonth {
                        end_field: YearMonthIntervalField::Year,
                        ..
                    })
                ) {
                    let m = months
                        .as_primitive_opt::<Int32Type>()
                        .ok_or_else(|| exec_datafusion_err!("expected Int32Array"))?;
                    Arc::new(m.unary::<_, Int32Type>(|v| v / 12))
                } else {
                    months
                };
                cast_leaf_with_error_class(&scaled, tgt_dt, &interval_opts)
            }
            (
                DataType::Float16 | DataType::Float32 | DataType::Float64,
                DataType::Decimal128(p, s),
            ) => {
                let flt = if matches!(src_dt, DataType::Float16) {
                    cast_with_options(array.as_ref(), &DataType::Float32, &opts)?
                } else {
                    Arc::clone(array)
                };
                ctx.invoke(FloatToDecimal::new(*p, *s, ctx.null_on_error()), &flt)
            }
            (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, DataType::Int32)
                if !ctx.ansi_mode =>
            {
                ctx.invoke(CastStringToInt32::new(), array)
            }
            _ => cast_leaf_with_error_class(array, tgt_dt, &opts),
        },
        _ => cast_with_options_euclid(array, tgt_dt, &opts),
    }
}
