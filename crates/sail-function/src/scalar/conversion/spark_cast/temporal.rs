// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowNativeTypeOp, ArrowPrimitiveType, AsArray, BooleanArray, Date32Array,
    Decimal128Array, Float16Array, GenericStringBuilder, IntervalDayTimeArray,
    IntervalMonthDayNanoArray, IntervalYearMonthArray, OffsetSizeTrait, PrimitiveArray,
    PrimitiveBuilder, StringViewBuilder, new_null_array,
};
use arrow::buffer::{NullBuffer, ScalarBuffer};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{
    ArrowTimestampType, DataType, Date32Type, Date64Type, Decimal32Type, Decimal64Type,
    Decimal128Type, Decimal256Type, DecimalType, DurationMicrosecondType, DurationMillisecondType,
    DurationNanosecondType, DurationSecondType, Field, Float16Type, Float32Type, Float64Type,
    Int32Type, Int64Type, IntervalDayTime, IntervalDayTimeType, IntervalMonthDayNano,
    IntervalMonthDayNanoType, IntervalUnit, IntervalYearMonthType, Time32MillisecondType,
    Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit, i256,
};
use datafusion_common::{Result, exec_datafusion_err, exec_err};
use half::f16;
use sail_common::datetime::calendar::{
    MICROS_PER_DAY, MILLIS_PER_DAY, NANOS_PER_DAY, NANOS_PER_MICRO, NANOS_PER_MILLI,
    NANOS_PER_SECOND, civil_from_days, ticks_per_day, ticks_per_second, write_iso_date,
    write_iso_time, write_iso_timestamp_with_span,
};
use sail_common::datetime::parse::{
    TimestampParseCache, TimestampParseOptions, evaluate_special_date, evaluate_special_timestamp,
    parse_date_string, parse_iso_timestamp_ticks_with_cache, parse_special_datetime,
    parse_time_nanoseconds,
};
use sail_common::datetime::timezone::{LocalSafeSpan, SparkTimeZone, UtcSpan};
use sail_common::spec::{DayTimeIntervalField, SparkIntervalMetadata, YearMonthIntervalField};
use sail_common_datafusion::array::record_batch::{
    cast_timestamp_array_tz_and_unit_masked, cast_with_options_euclid, relabel_array,
};
use sail_common_datafusion::data_type::{
    needs_interval_field_truncation, needs_time_precision_truncation,
};
use sail_common_datafusion::display::{
    ArrayFormatter, FormatOptions, write_spark_f32, write_spark_f64,
};
use sail_common_datafusion::metadata::{
    field_spark_interval_metadata, field_time_precision, time_precision_for_data_type,
};
use sail_sql_analyzer::literal::interval::{IntervalValue, parse_interval_with_qualifier};
use sail_sql_analyzer::parser::parse_interval;

use super::container::{SparkCastContext, mask_inactive};
use super::semantics::day_time_end_field_multiplier;
use crate::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use crate::scalar::conversion::float_to_decimal::FloatToDecimal;
use crate::scalar::datetime::time::truncate_nanos;
use crate::scalar::datetime::timestamp::numeric::{
    NumericTimestampMode, eval_temporal_to_numeric_array, timestamp_from_seconds,
};
use crate::scalar::datetime::utils::common::{
    StringArgAccessor, finish_timestamp_array, time_tick_i64, with_time_array,
    with_timestamp_array, with_timestamp_unit,
};

#[inline]
fn cast_mismatch<T>(src: &DataType, tgt: &DataType) -> Result<T> {
    exec_err!("[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast {src} to {tgt}")
}

// ---------------------------------------------------------------------------
// K5.2: Direct `fmt::Write` into `GenericStringBuilder` (zero per-row String allocs)
// ---------------------------------------------------------------------------

trait StringOutputSink: fmt::Write {
    fn append_null(&mut self);
    fn commit_row(&mut self);
    fn finish_array(self) -> ArrayRef;
}

impl<O: OffsetSizeTrait> StringOutputSink for GenericStringBuilder<O> {
    #[inline]
    fn append_null(&mut self) {
        GenericStringBuilder::append_null(self);
    }

    #[inline]
    fn commit_row(&mut self) {
        GenericStringBuilder::append_value(self, "");
    }

    fn finish_array(mut self) -> ArrayRef {
        Arc::new(GenericStringBuilder::finish(&mut self))
    }
}

struct StringViewSink {
    builder: StringViewBuilder,
    scratch: String,
}

impl StringViewSink {
    fn with_capacity(rows: usize) -> Self {
        Self {
            builder: StringViewBuilder::with_capacity(rows),
            scratch: String::with_capacity(48),
        }
    }
}

impl fmt::Write for StringViewSink {
    #[inline]
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.scratch.push_str(s);
        Ok(())
    }
}

impl StringOutputSink for StringViewSink {
    #[inline]
    fn append_null(&mut self) {
        self.builder.append_null();
    }

    #[inline]
    fn commit_row(&mut self) {
        self.builder.append_value(&self.scratch);
        self.scratch.clear();
    }

    fn finish_array(mut self) -> ArrayRef {
        Arc::new(self.builder.finish())
    }
}

fn format_fast_into<S: StringOutputSink>(
    array: &ArrayRef,
    spark_tz: &SparkTimeZone,
    mut sink: S,
) -> Result<Option<ArrayRef>> {
    match array.data_type() {
        DataType::Float16 => {
            let prim = array
                .as_primitive_opt::<Float16Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Float16Array"))?;
            for i in 0..prim.len() {
                if prim.is_null(i) {
                    sink.append_null();
                } else {
                    write_spark_f32(prim.value(i).to_f32(), &mut sink)
                        .map_err(|e| exec_datafusion_err!("{e}"))?;
                    sink.commit_row();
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
                    write_spark_f32(prim.value(i), &mut sink)
                        .map_err(|e| exec_datafusion_err!("{e}"))?;
                    sink.commit_row();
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
                    write_spark_f64(prim.value(i), &mut sink)
                        .map_err(|e| exec_datafusion_err!("{e}"))?;
                    sink.commit_row();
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
                        write_iso_timestamp_with_span(
                            &mut sink,
                            prim.value(i),
                            <T as ArrowTimestampType>::UNIT,
                            tz,
                            &mut span,
                        )
                        .map_err(|e| exec_datafusion_err!("{e}"))?;
                        sink.commit_row();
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
                    let (y, m, d) = civil_from_days(i64::from(prim.value(i)));
                    write_iso_date(&mut sink, y, m, d).map_err(|e| exec_datafusion_err!("{e}"))?;
                    sink.commit_row();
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
                    let (y, m, d) = civil_from_days(prim.value(i).div_euclid(MILLIS_PER_DAY));
                    write_iso_date(&mut sink, y, m, d).map_err(|e| exec_datafusion_err!("{e}"))?;
                    sink.commit_row();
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
                        write_iso_time(&mut sink, time_tick_i64(prim.value(i)), unit)
                            .map_err(|e| exec_datafusion_err!("{e}"))?;
                        sink.commit_row();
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
    for i in 0..array.len() {
        if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
            sink.append_null();
        } else {
            formatter.value(i).write(&mut sink)?;
            sink.commit_row();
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

pub(crate) fn convert_to_string_leaf(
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
            StringViewSink::with_capacity(array.len())
        }),
        _ => cast_mismatch(array.data_type(), tgt_dt),
    }
}

// ---------------------------------------------------------------------------
// K7: Single-day `LocalSafeSpan` & UTC fast-path temporal conversion kernels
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
    let fixed_offset_us = is_ltz
        .then(|| tz.fixed_offset_secs())
        .flatten()
        .map(|s| i128::from(s) * 1_000_000);
    let span = std::cell::Cell::new(None::<LocalSafeSpan>);

    with_time_array!(array, |_T, arr, unit| {
        let scale_to_ns = i128::from(NANOS_PER_SECOND / ticks_per_second(unit));
        let convert = |raw: i128| -> Option<i64> {
            let ns = raw.checked_mul(scale_to_ns)?;
            let local_us = day_micros + ns.div_euclid(1_000);
            let sub_ns = ns.rem_euclid(1_000);
            let base_us = if !is_ltz {
                local_us
            } else if let Some(off_us) = fixed_offset_us {
                local_us - off_us
            } else if let Ok(local_us_i64) = i64::try_from(local_us) {
                let mut s = span.get();
                let utc =
                    tz.local_to_utc_ticks_with_span(local_us_i64, TimeUnit::Microsecond, &mut s)?;
                span.set(s);
                i128::from(utc)
            } else {
                i128::from(tz.local_to_utc_micros_i128(local_us)?)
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
    let tpd = ticks_per_day(target_unit);
    let is_utc_arith = !is_ltz || spark_tz.is_fixed_zero_offset();
    let span = std::cell::Cell::new(None::<LocalSafeSpan>);
    let convert_days = |days_i64: i64| -> Option<i64> {
        if is_utc_arith {
            days_i64.checked_mul(tpd)
        } else {
            let days = i32::try_from(days_i64).ok()?;
            let mut s = span.get();
            let res = spark_tz.days_to_utc_ticks_with_span(days, target_unit, &mut s);
            span.set(s);
            res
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
    let is_utc_arith = !is_ltz || spark_tz.is_fixed_zero_offset();
    let span = std::cell::Cell::new(None::<UtcSpan>);
    let out: Date32Array = with_timestamp_array!(array, |T, prim| {
        let unit = <T as ArrowTimestampType>::UNIT;
        let tpd = ticks_per_day(unit);
        let to_days = |ticks: i64| -> Option<i32> {
            if is_utc_arith {
                i32::try_from(ticks.div_euclid(tpd)).ok()
            } else {
                let mut s = span.get();
                let res = spark_tz.utc_ticks_to_days_with_span(ticks, unit, &mut s);
                span.set(s);
                res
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

// ---------------------------------------------------------------------------
// K6: Direct `PrimitiveArray::unary` / `PrimitiveBuilder` `TIME(0..=9)` casts
// ---------------------------------------------------------------------------

#[inline]
fn timestamp_ticks_to_tod_nanos(
    ticks: i64,
    unit: TimeUnit,
    tz: Option<&SparkTimeZone>,
    span: &mut Option<UtcSpan>,
) -> i64 {
    let tps = ticks_per_second(unit);
    let tpd = ticks_per_day(unit);
    let scale = NANOS_PER_SECOND / tps;
    if let Some(tz) = tz {
        let off = tz.offset_secs_at_utc_ticks_with_span(ticks, unit, span);
        let local_ticks = i128::from(ticks) + i128::from(off) * i128::from(tps);
        (local_ticks.rem_euclid(i128::from(tpd)) as i64) * scale
    } else {
        ticks.rem_euclid(tpd) * scale
    }
}

fn cast_to_time_typed<Out: ArrowPrimitiveType>(
    array: &ArrayRef,
    precision: u8,
    out_ns_per_tick: i64,
    ctx: &SparkCastContext,
    nanos_to_out: impl Fn(i64) -> Out::Native,
) -> Result<ArrayRef> {
    let quantize =
        |ns: i64| -> Out::Native { nanos_to_out(truncate_nanos(ns, precision) / out_ns_per_tick) };
    match array.data_type() {
        dt if dt.is_string() => {
            let safe = ctx.null_on_error();
            let acc = StringArgAccessor::try_from_array(array)?;
            let mut builder = PrimitiveBuilder::<Out>::with_capacity(acc.len());
            for i in 0..acc.len() {
                let Some(s) = acc.value_at(i) else {
                    builder.append_null();
                    continue;
                };
                match parse_time_nanoseconds(s) {
                    Some(ns) => builder.append_value(quantize(ns)),
                    None if safe => builder.append_null(),
                    None => {
                        let sql_value = s.replace('\\', "\\\\").replace('\'', "\\'");
                        return exec_err!(
                            "[CAST_INVALID_INPUT] The value '{sql_value}' of the type \"STRING\" cannot be cast to \"TIME({precision})\" because it is malformed."
                        );
                    }
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Time32(_) | DataType::Time64(_) => with_time_array!(array, |_T, a, unit| {
            let scale = NANOS_PER_SECOND / ticks_per_second(unit);
            let out: PrimitiveArray<Out> =
                a.unary(|raw| quantize(time_tick_i64(raw).saturating_mul(scale)));
            Ok(Arc::new(out) as ArrayRef)
        }),
        DataType::Timestamp(_, tz_opt) => {
            let tz = tz_opt.is_some().then_some(&ctx.spark_tz);
            let span = std::cell::Cell::new(None::<UtcSpan>);
            with_timestamp_array!(array, |T, a| {
                let unit = <T as ArrowTimestampType>::UNIT;
                let out: PrimitiveArray<Out> = a.unary(|ticks| {
                    let mut s = span.get();
                    let ns = timestamp_ticks_to_tod_nanos(ticks, unit, tz, &mut s);
                    span.set(s);
                    quantize(ns)
                });
                Ok(Arc::new(out) as ArrayRef)
            })
        }
        other => cast_mismatch(other, &Out::DATA_TYPE),
    }
}

fn cast_to_time_array(
    array: &ArrayRef,
    target_field: &Field,
    ctx: &SparkCastContext,
) -> Result<ArrayRef> {
    let precision = field_time_precision(target_field)
        .or_else(|| time_precision_for_data_type(target_field.data_type()))
        .unwrap_or(6);
    match target_field.data_type() {
        DataType::Time64(TimeUnit::Microsecond) => cast_to_time_typed::<Time64MicrosecondType>(
            array,
            precision,
            NANOS_PER_MICRO,
            ctx,
            std::convert::identity,
        ),
        DataType::Time64(TimeUnit::Nanosecond) => cast_to_time_typed::<Time64NanosecondType>(
            array,
            precision,
            1,
            ctx,
            std::convert::identity,
        ),
        DataType::Time32(TimeUnit::Second) => {
            cast_to_time_typed::<Time32SecondType>(array, precision, NANOS_PER_SECOND, ctx, |v| {
                v as i32
            })
        }
        DataType::Time32(TimeUnit::Millisecond) => cast_to_time_typed::<Time32MillisecondType>(
            array,
            precision,
            NANOS_PER_MILLI,
            ctx,
            |v| v as i32,
        ),
        other => cast_mismatch(array.data_type(), other),
    }
}

// ---------------------------------------------------------------------------
// #D2: Direct String -> Interval / Duration & Duration -> CalendarInterval kernels
// ---------------------------------------------------------------------------

fn parse_interval_string(
    value: &str,
    qualifier: Option<SparkIntervalMetadata>,
) -> Result<IntervalValue> {
    match qualifier {
        Some(q) => parse_interval_with_qualifier(value, q),
        None => parse_interval(value),
    }
    .map_err(|e| exec_datafusion_err!("[CAST_INVALID_INPUT] {e}"))
}

fn string_to_year_month_months(
    value: &str,
    qualifier: Option<SparkIntervalMetadata>,
) -> Result<i32> {
    match parse_interval_string(value, qualifier)? {
        IntervalValue::YearMonth { months, .. } => Ok(months),
        IntervalValue::Microsecond { .. } | IntervalValue::MonthDayNanosecond { .. } => {
            exec_err!("[CAST_INVALID_INPUT] expected year-month interval, but got: {value}")
        }
    }
}

fn string_to_day_time_micros(value: &str, qualifier: Option<SparkIntervalMetadata>) -> Result<i64> {
    match parse_interval_string(value, qualifier)? {
        IntervalValue::Microsecond { microseconds, .. } => Ok(microseconds),
        IntervalValue::YearMonth { .. } | IntervalValue::MonthDayNanosecond { .. } => {
            exec_err!("[CAST_INVALID_INPUT] expected day-time interval, but got: {value}")
        }
    }
}

fn micros_to_calendar_interval(microseconds: i64) -> Result<IntervalMonthDayNano> {
    let days = i32::try_from(microseconds / MICROS_PER_DAY).map_err(|_| {
        exec_datafusion_err!(
            "[ARITHMETIC_OVERFLOW] microseconds overflow for calendar interval: {microseconds}"
        )
    })?;
    Ok(IntervalMonthDayNano {
        months: 0,
        days,
        nanoseconds: (microseconds % MICROS_PER_DAY) * NANOS_PER_MICRO,
    })
}

fn string_to_calendar_interval(value: &str) -> Result<IntervalMonthDayNano> {
    let interval =
        parse_interval(value).map_err(|e| exec_datafusion_err!("[CAST_INVALID_INPUT] {e}"))?;
    match interval {
        IntervalValue::YearMonth { months, .. } => Ok(IntervalMonthDayNano {
            months,
            days: 0,
            nanoseconds: 0,
        }),
        IntervalValue::Microsecond { microseconds, .. } => {
            micros_to_calendar_interval(microseconds)
        }
        IntervalValue::MonthDayNanosecond {
            months,
            days,
            nanoseconds,
        } => Ok(IntervalMonthDayNano {
            months,
            days,
            nanoseconds,
        }),
    }
}

fn cast_string_array_to_primitive<Out: ArrowPrimitiveType>(
    array: &ArrayRef,
    safe: bool,
    mut parse_one: impl FnMut(&str) -> Result<Out::Native>,
) -> Result<ArrayRef> {
    let acc = StringArgAccessor::try_from_array(array)?;
    let mut builder = PrimitiveBuilder::<Out>::with_capacity(acc.len());
    for i in 0..acc.len() {
        let Some(s) = acc.value_at(i) else {
            builder.append_null();
            continue;
        };
        match parse_one(s) {
            Ok(v) => builder.append_value(v),
            Err(_) if safe => builder.append_null(),
            Err(e) => return Err(e),
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn cast_string_array_to_duration(
    array: &ArrayRef,
    unit: TimeUnit,
    qualifier: Option<SparkIntervalMetadata>,
    safe: bool,
) -> Result<ArrayRef> {
    let scale_us = |s: &str| -> Result<i64> {
        let us = string_to_day_time_micros(s, qualifier)?;
        match unit {
            TimeUnit::Second => Ok(us / 1_000_000),
            TimeUnit::Millisecond => Ok(us / 1_000),
            TimeUnit::Microsecond => Ok(us),
            TimeUnit::Nanosecond => us.checked_mul(NANOS_PER_MICRO).ok_or_else(|| {
                exec_datafusion_err!("[ARITHMETIC_OVERFLOW] nanosecond duration overflow: '{s}'")
            }),
        }
    };
    match unit {
        TimeUnit::Second => {
            cast_string_array_to_primitive::<DurationSecondType>(array, safe, scale_us)
        }
        TimeUnit::Millisecond => {
            cast_string_array_to_primitive::<DurationMillisecondType>(array, safe, scale_us)
        }
        TimeUnit::Microsecond => {
            cast_string_array_to_primitive::<DurationMicrosecondType>(array, safe, scale_us)
        }
        TimeUnit::Nanosecond => {
            cast_string_array_to_primitive::<DurationNanosecondType>(array, safe, scale_us)
        }
    }
}

fn cast_duration_to_calendar_interval(
    array: &ArrayRef,
    unit: TimeUnit,
    safe: bool,
) -> Result<ArrayRef> {
    let raw = arrow::compute::cast(array.as_ref(), &DataType::Int64)?;
    let prim = raw
        .as_primitive_opt::<Int64Type>()
        .ok_or_else(|| exec_datafusion_err!("expected Int64Array"))?;
    let convert = |v: i64| -> Option<IntervalMonthDayNano> {
        let total_ns = match unit {
            TimeUnit::Second => i128::from(v) * i128::from(NANOS_PER_SECOND),
            TimeUnit::Millisecond => i128::from(v) * i128::from(NANOS_PER_MILLI),
            TimeUnit::Microsecond => i128::from(v) * i128::from(NANOS_PER_MICRO),
            TimeUnit::Nanosecond => i128::from(v),
        };
        let days = i32::try_from(total_ns / i128::from(NANOS_PER_DAY)).ok()?;
        let nanoseconds = i64::try_from(total_ns % i128::from(NANOS_PER_DAY)).ok()?;
        Some(IntervalMonthDayNano {
            months: 0,
            days,
            nanoseconds,
        })
    };
    let out: IntervalMonthDayNanoArray = if safe {
        prim.unary_opt(convert)
    } else {
        prim.try_unary(|v| {
            convert(v).ok_or_else(|| {
                exec_datafusion_err!(
                    "[ARITHMETIC_OVERFLOW] duration overflow for calendar interval: {v}"
                )
            })
        })?
    };
    Ok(Arc::new(out))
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
                .as_primitive_opt::<IntervalYearMonthType>()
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

pub(crate) fn convert_leaf(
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

    let array = &mask_inactive(raw_array, active)?;
    let opts = ctx.cast_options();
    let interval_opts = CastOptions {
        safe: ctx.is_try,
        ..Default::default()
    };

    match tgt_dt {
        // #D2: Explicit `Boolean -> Float16`
        DataType::Float16 if src_dt == &DataType::Boolean => {
            let b = array
                .as_boolean_opt()
                .ok_or_else(|| exec_datafusion_err!("expected BooleanArray"))?;
            let vals: ScalarBuffer<f16> = (0..b.len())
                .map(|i| {
                    if b.is_valid(i) && b.value(i) {
                        f16::ONE
                    } else {
                        f16::ZERO
                    }
                })
                .collect();
            Ok(Arc::new(Float16Array::new(vals, b.nulls().cloned())))
        }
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
        DataType::Interval(IntervalUnit::YearMonth) if src_dt.is_string() => {
            let qualifier = field_spark_interval_metadata(target_field)?;
            cast_string_array_to_primitive::<IntervalYearMonthType>(array, ctx.is_try, |s| {
                string_to_year_month_months(s, qualifier)
            })
        }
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
        // #D2: All 4 `Duration(Second | Millisecond | Microsecond | Nanosecond)` units from String
        DataType::Duration(unit) if src_dt.is_string() => {
            let qualifier = field_spark_interval_metadata(target_field)?;
            cast_string_array_to_duration(array, *unit, qualifier, ctx.is_try)
        }
        // #D2: `String -> Interval(IntervalUnit::DayTime)`
        DataType::Interval(IntervalUnit::DayTime) if src_dt.is_string() => {
            let qualifier = field_spark_interval_metadata(target_field)?;
            let out = cast_string_array_to_primitive::<IntervalDayTimeType>(
                array,
                ctx.is_try,
                |s| {
                    let us = string_to_day_time_micros(s, qualifier)?;
                    let days = i32::try_from(us / MICROS_PER_DAY).map_err(|_| {
                        exec_datafusion_err!(
                            "[ARITHMETIC_OVERFLOW] days overflow for day-time interval: '{s}'"
                        )
                    })?;
                    let ms = i32::try_from((us % MICROS_PER_DAY) / 1_000).map_err(|_| {
                        exec_datafusion_err!(
                            "[ARITHMETIC_OVERFLOW] milliseconds overflow for day-time interval: '{s}'"
                        )
                    })?;
                    Ok(IntervalDayTime::new(days, ms))
                },
            )?;
            Ok(Arc::new(
                out.as_primitive::<IntervalDayTimeType>().clone() as IntervalDayTimeArray
            ))
        }
        DataType::Interval(IntervalUnit::MonthDayNano) if src_dt.is_string() => {
            cast_string_array_to_primitive::<IntervalMonthDayNanoType>(
                array,
                ctx.null_on_error(),
                string_to_calendar_interval,
            )
        }
        DataType::Interval(IntervalUnit::MonthDayNano)
            if matches!(src_dt, DataType::Duration(_)) =>
        {
            let DataType::Duration(unit) = src_dt else {
                return cast_mismatch(src_dt, tgt_dt);
            };
            cast_duration_to_calendar_interval(array, *unit, ctx.is_try)
        }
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
            // #D2: Explicit `Float16 -> Boolean` (`0.0` / `-0.0` -> `false`, non-zero / `NaN` -> `true`)
            DataType::Float16 => {
                let p = array
                    .as_primitive_opt::<Float16Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Float16Array"))?;
                Ok(Arc::new(BooleanArray::from_unary(p, |v| v.to_f32() != 0.0)))
            }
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
                let ym = array
                    .as_primitive_opt::<IntervalYearMonthType>()
                    .ok_or_else(|| exec_datafusion_err!("expected IntervalYearMonthArray"))?;
                let months: PrimitiveArray<Int32Type> = ym.reinterpret_cast::<Int32Type>();
                let scaled: ArrayRef = if matches!(
                    field_spark_interval_metadata(source_field)?,
                    Some(SparkIntervalMetadata::YearMonth {
                        end_field: YearMonthIntervalField::Year,
                        ..
                    })
                ) {
                    Arc::new(months.unary::<_, Int32Type>(|v| v / 12))
                } else {
                    Arc::new(months)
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
