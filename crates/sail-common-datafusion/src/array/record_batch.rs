// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::io::Cursor;
use std::sync::Arc;

use arrow_select::concat::concat;
use arrow_select::take::take;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use datafusion::arrow::array::{
    Array, ArrayData, ArrayRef, AsArray, BooleanArray, Date32Array, Date64Array, DictionaryArray,
    FixedSizeBinaryArray, FixedSizeListArray, GenericListArray, GenericListViewArray,
    LargeListArray, LargeListViewArray, LargeStringBuilder, ListArray, ListViewArray, MapArray,
    OffsetSizeTrait, PrimitiveArray, RecordBatch, RecordBatchOptions, StringBuilder,
    StringViewBuilder, StructArray, UInt32Array, downcast_integer_array, make_array,
    new_empty_array, new_null_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::cast_with_options;
use datafusion::arrow::datatypes::{
    ArrowNativeType, ArrowTimestampType, DataType, Field, FieldRef, Fields, Int16Type, Int32Type,
    Int64Type, RunEndIndexType, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::temporal_conversions::{
    as_datetime, date32_to_datetime, date64_to_datetime,
};
use datafusion_common::cast::{as_large_string_array, as_string_array, as_string_view_array};
use datafusion_common::format::DEFAULT_CAST_OPTIONS;
use datafusion_common::{DataFusionError, Result, exec_datafusion_err, exec_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use parquet_variant_compute::{VariantArray, json_to_variant, unshred_variant};
use sail_common::utils::string::{delta_col_key, spark_case_insensitive_name_key};

use crate::utils::datetime::{SparkZone, localize_with_fallback};

#[inline]
fn strict_cast(array: &dyn Array, target_type: &DataType) -> Result<ArrayRef> {
    Ok(cast_with_options(
        array,
        target_type,
        &DEFAULT_CAST_OPTIONS,
    )?)
}

#[inline]
fn borrowed_or_folded_key<'a>(name: &'a str, fold: fn(&str) -> String) -> Cow<'a, str> {
    if !name
        .bytes()
        .any(|b| b.is_ascii_uppercase() || !b.is_ascii())
    {
        Cow::Borrowed(name)
    } else {
        Cow::Owned(fold(name))
    }
}

fn mask_inactive_rows(src: &ArrayRef, parent_nulls: Option<&NullBuffer>) -> Result<ArrayRef> {
    let Some(mask) = parent_nulls.filter(|m| m.null_count() > 0) else {
        return Ok(Arc::clone(src));
    };
    let hidden = BooleanArray::from_iter((0..src.len()).map(|i| Some(mask.is_null(i))));
    Ok(datafusion::arrow::compute::nullif(src.as_ref(), &hidden)?)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StructFieldMatchMode {
    /// Exact field-name match (`a == b`); fills missing nullable target fields with null.
    ExactName,
    /// `Locale.ROOT` case-insensitive match (`delta_col_key`);
    /// rejects ambiguous duplicate matches in source struct; fills missing nullable target fields.
    CaseInsensitiveName,
    /// Strict equal-arity ordinal positional match (`src.num_columns() == dst.len()`),
    /// preserving `sail-python-udf` and SQL positional `INSERT` equal-arity validation.
    Positional,
    /// Exact field-name match (`a == b`); errors on any missing target field even if nullable
    /// (used by SQL `INSERT INTO ... BY NAME` when `caseSensitive = true` and `!mergeSchema`).
    ExactNameStrict,
    /// `Locale.ROOT` case-insensitive match (`delta_col_key`);
    /// errors on any missing target field even if nullable.
    CaseInsensitiveNameStrict,
    /// Prefix ordinal positional match (`src.num_columns() <= dst.len()`);
    /// pads trailing missing nullable target fields with null (`mergeSchema` / evolved unions).
    PositionalPrefix,
    /// Spark SQL Catalyst case-insensitive match (`spark_case_insensitive_name_key`);
    /// rejects ambiguous duplicate matches in source struct; fills missing nullable target fields.
    SparkCaseInsensitiveName,
    /// Spark SQL Catalyst case-insensitive match (`spark_case_insensitive_name_key`);
    /// errors on any missing target field even if nullable (SQL `INSERT INTO ... BY NAME`, DML).
    SparkCaseInsensitiveNameStrict,
}

impl StructFieldMatchMode {
    pub const fn to_proto_u32(self) -> u32 {
        match self {
            Self::ExactName => 0,
            Self::CaseInsensitiveName => 1,
            Self::Positional => 2,
            Self::ExactNameStrict => 3,
            Self::CaseInsensitiveNameStrict => 4,
            Self::PositionalPrefix => 5,
            Self::SparkCaseInsensitiveName => 6,
            Self::SparkCaseInsensitiveNameStrict => 7,
        }
    }

    pub fn from_proto_u32(value: u32) -> Result<Self> {
        match value {
            0 => Ok(Self::ExactName),
            1 => Ok(Self::CaseInsensitiveName),
            2 => Ok(Self::Positional),
            3 => Ok(Self::ExactNameStrict),
            4 => Ok(Self::CaseInsensitiveNameStrict),
            5 => Ok(Self::PositionalPrefix),
            6 => Ok(Self::SparkCaseInsensitiveName),
            7 => Ok(Self::SparkCaseInsensitiveNameStrict),
            other => plan_err!("invalid StructFieldMatchMode tag: {other}"),
        }
    }

    pub const fn allows_missing_nullable(self) -> bool {
        matches!(
            self,
            Self::ExactName
                | Self::CaseInsensitiveName
                | Self::PositionalPrefix
                | Self::SparkCaseInsensitiveName
        )
    }
}

pub fn cast_record_batch_positionally(
    batch: RecordBatch,
    schema: SchemaRef,
) -> Result<RecordBatch> {
    let fields = schema.fields();
    let batch_schema = batch.schema();
    let batch_fields = batch_schema.fields();
    let columns = batch.columns();
    let columns = fields
        .iter()
        .zip(columns.iter().enumerate())
        .map(|(field, (idx, column))| {
            let src_field = batch_fields.get(idx).map(AsRef::as_ref);
            cast_field_recursively(
                column,
                src_field,
                field.as_ref(),
                StructFieldMatchMode::Positional,
            )
        })
        .collect::<Result<Vec<_>>>()?;
    if columns.is_empty() {
        Ok(RecordBatch::try_new_with_options(
            schema,
            columns,
            &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
        )?)
    } else {
        Ok(RecordBatch::try_new(schema, columns)?)
    }
}

/// Cast a RecordBatch to a target schema with relaxed timezone handling.
///
/// This function is similar to `cast_record_batch` but handles timestamp timezone
/// differences more gracefully by reinterpreting timezone metadata without converting
/// the underlying values. This is useful for Iceberg writes where timezone metadata
/// needs to be adjusted but the actual timestamp values should remain unchanged.
pub fn cast_record_batch_relaxed_tz(
    batch: &RecordBatch,
    target: &SchemaRef,
) -> Result<RecordBatch> {
    if target.fields().is_empty() {
        return Ok(RecordBatch::try_new_with_options(
            target.clone(),
            vec![],
            &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
        )?);
    }
    let batch_schema = batch.schema();
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target.fields().len());

    for field in target.fields() {
        let idx = batch_schema.index_of(field.name());
        let (src, src_field) = match idx {
            Ok(i) => (
                batch.column(i),
                batch_schema.fields().get(i).map(AsRef::as_ref),
            ),
            Err(_) => {
                if field.is_nullable() || matches!(field.data_type(), DataType::Null) {
                    cols.push(new_safe_null_array(field, batch.num_rows())?);
                    continue;
                } else {
                    return Err(DataFusionError::Plan(format!(
                        "Missing required column '{}' in input batch",
                        field.name()
                    )));
                }
            }
        };

        let casted = cast_field_recursively(
            src,
            src_field,
            field.as_ref(),
            StructFieldMatchMode::ExactName,
        )?;
        cols.push(casted);
    }

    if cols.is_empty() {
        Ok(RecordBatch::try_new_with_options(
            target.clone(),
            cols,
            &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
        )?)
    } else {
        Ok(RecordBatch::try_new(target.clone(), cols)?)
    }
}

pub fn cast_record_batch_case_insensitive(
    batch: &RecordBatch,
    target: &SchemaRef,
) -> Result<RecordBatch> {
    if target.fields().is_empty() {
        return Ok(RecordBatch::try_new_with_options(
            target.clone(),
            vec![],
            &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
        )?);
    }
    let batch_schema = batch.schema();
    let batch_fields = batch_schema.fields();
    let src_keys: Vec<Cow<'_, str>> = batch_fields
        .iter()
        .map(|f| borrowed_or_folded_key(f.name(), delta_col_key))
        .collect();
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target.fields().len());

    for field in target.fields() {
        let target_key = borrowed_or_folded_key(field.name(), delta_col_key);
        let mut matched: Option<(usize, &FieldRef)> = None;
        for (idx, (candidate, candidate_key)) in batch_fields.iter().zip(&src_keys).enumerate() {
            if candidate_key.as_ref() == target_key.as_ref() {
                if matched.is_some() {
                    return plan_err!(
                        "Ambiguous case-insensitive column match for '{}'",
                        field.name()
                    );
                }
                matched = Some((idx, candidate));
            }
        }
        let Some((idx, src_field)) = matched else {
            if field.is_nullable() || matches!(field.data_type(), DataType::Null) {
                cols.push(new_safe_null_array(field, batch.num_rows())?);
                continue;
            } else {
                return Err(DataFusionError::Plan(format!(
                    "Missing required column '{}' in input batch",
                    field.name()
                )));
            }
        };
        let casted = cast_field_recursively(
            batch.column(idx),
            Some(src_field.as_ref()),
            field.as_ref(),
            StructFieldMatchMode::CaseInsensitiveName,
        )?;
        cols.push(casted);
    }

    if cols.is_empty() {
        Ok(RecordBatch::try_new_with_options(
            target.clone(),
            cols,
            &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
        )?)
    } else {
        Ok(RecordBatch::try_new(target.clone(), cols)?)
    }
}

/// Helper function to handle timezone adjustment for timestamp arrays.
fn adjust_timestamp_timezone<T>(array: &ArrayRef, target_tz: Option<Arc<str>>) -> Result<ArrayRef>
where
    T: ArrowTimestampType,
{
    let timestamp_array = array
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Failed to downcast to timestamp array type: {:?}",
                array.data_type()
            ))
        })?;

    Ok(Arc::new(
        timestamp_array.clone().with_timezone_opt(target_tz),
    ))
}

fn adjust_timestamp_timezone_by_unit(
    array: &ArrayRef,
    unit: TimeUnit,
    target_tz: Option<Arc<str>>,
) -> Result<ArrayRef> {
    match unit {
        TimeUnit::Second => adjust_timestamp_timezone::<TimestampSecondType>(array, target_tz),
        TimeUnit::Millisecond => {
            adjust_timestamp_timezone::<TimestampMillisecondType>(array, target_tz)
        }
        TimeUnit::Microsecond => {
            adjust_timestamp_timezone::<TimestampMicrosecondType>(array, target_tz)
        }
        TimeUnit::Nanosecond => {
            adjust_timestamp_timezone::<TimestampNanosecondType>(array, target_tz)
        }
    }
}

fn is_utc_timezone_label(tz: &str) -> bool {
    tz.eq_ignore_ascii_case("UTC")
        || tz.eq_ignore_ascii_case("GMT")
        || tz.eq_ignore_ascii_case("UT")
        || tz.eq_ignore_ascii_case("Z")
        || matches!(tz, "+00:00" | "-00:00" | "+0000" | "-0000" | "+00" | "-00")
}

fn localize_naive_in_spark_zone(
    zone: &SparkZone,
    datetime: &NaiveDateTime,
) -> std::result::Result<DateTime<Utc>, ArrowError> {
    let res = match zone {
        SparkZone::Fixed(offset) => localize_with_fallback(offset, datetime),
        SparkZone::Named(tz) => localize_with_fallback(tz, datetime),
    };
    res.map_err(|e| ArrowError::CastError(e.to_string()))
}

fn convert_utc_timestamp_to_local_ntz_typed<T: ArrowTimestampType>(
    array: &ArrayRef,
    zone: &SparkZone,
) -> Result<ArrayRef> {
    let ts_array = array
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Failed to downcast to timestamp array type: {:?}",
                array.data_type()
            ))
        })?;
    let converted: PrimitiveArray<T> = ts_array.try_unary(|v| {
        let naive_utc = as_datetime::<T>(v).ok_or_else(|| {
            ArrowError::CastError(format!("Timestamp value {v} out of chrono range"))
        })?;
        let utc_instant = naive_utc.and_utc();
        let local_dt = zone.local_datetime(&utc_instant).ok_or_else(|| {
            ArrowError::CastError(format!(
                "Local wall-clock timestamp {utc_instant} out of chrono range"
            ))
        })?;
        T::from_naive_datetime(local_dt, None).ok_or_else(|| {
            ArrowError::CastError(format!(
                "Local wall-clock timestamp {local_dt} out of target unit range"
            ))
        })
    })?;
    Ok(Arc::new(converted))
}

fn convert_utc_timestamp_to_local_ntz(
    src: &ArrayRef,
    src_unit: TimeUnit,
    dst_unit: TimeUnit,
    session_timezone: Option<&str>,
) -> Result<ArrayRef> {
    let scaled = if src_unit == dst_unit {
        Arc::clone(src)
    } else {
        strict_cast(
            src.as_ref(),
            &DataType::Timestamp(dst_unit, Some(Arc::from("UTC"))),
        )?
    };
    let tz_str = session_timezone.unwrap_or("UTC");
    if is_utc_timezone_label(tz_str) {
        return adjust_timestamp_timezone_by_unit(&scaled, dst_unit, None);
    }
    let zone = SparkZone::parse(tz_str)?;
    match dst_unit {
        TimeUnit::Second => {
            convert_utc_timestamp_to_local_ntz_typed::<TimestampSecondType>(&scaled, &zone)
        }
        TimeUnit::Millisecond => {
            convert_utc_timestamp_to_local_ntz_typed::<TimestampMillisecondType>(&scaled, &zone)
        }
        TimeUnit::Microsecond => {
            convert_utc_timestamp_to_local_ntz_typed::<TimestampMicrosecondType>(&scaled, &zone)
        }
        TimeUnit::Nanosecond => {
            convert_utc_timestamp_to_local_ntz_typed::<TimestampNanosecondType>(&scaled, &zone)
        }
    }
}

fn convert_local_ntz_to_utc_typed<SrcT: ArrowTimestampType, DstT: ArrowTimestampType>(
    src: &ArrayRef,
    zone: &SparkZone,
    target_tz: Arc<str>,
) -> Result<ArrayRef> {
    let ts_array = src
        .as_any()
        .downcast_ref::<PrimitiveArray<SrcT>>()
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Failed to downcast to timestamp array type: {:?}",
                src.data_type()
            ))
        })?;
    let converted: PrimitiveArray<DstT> = ts_array.try_unary(|v| {
        let naive_local = as_datetime::<SrcT>(v).ok_or_else(|| {
            ArrowError::CastError(format!("Timestamp value {v} out of chrono range"))
        })?;
        let utc_instant = localize_naive_in_spark_zone(zone, &naive_local)?;
        DstT::from_naive_datetime(utc_instant.naive_utc(), None).ok_or_else(|| {
            ArrowError::CastError(format!(
                "UTC timestamp {utc_instant} out of target unit range"
            ))
        })
    })?;
    Ok(Arc::new(converted.with_timezone(target_tz)))
}

fn convert_local_ntz_to_utc_timestamp(
    src: &ArrayRef,
    src_unit: TimeUnit,
    dst_unit: TimeUnit,
    session_timezone: Option<&str>,
    target_tz: &Arc<str>,
) -> Result<ArrayRef> {
    let tz_str = session_timezone.unwrap_or("UTC");
    if is_utc_timezone_label(tz_str) {
        let scaled = if src_unit == dst_unit {
            Arc::clone(src)
        } else {
            strict_cast(src.as_ref(), &DataType::Timestamp(dst_unit, None))?
        };
        return adjust_timestamp_timezone_by_unit(&scaled, dst_unit, Some(Arc::clone(target_tz)));
    }
    let zone = SparkZone::parse(tz_str)?;
    macro_rules! dispatch_dst {
        ($src_ty:ty) => {
            match dst_unit {
                TimeUnit::Second => convert_local_ntz_to_utc_typed::<$src_ty, TimestampSecondType>(
                    src,
                    &zone,
                    Arc::clone(target_tz),
                ),
                TimeUnit::Millisecond => convert_local_ntz_to_utc_typed::<
                    $src_ty,
                    TimestampMillisecondType,
                >(src, &zone, Arc::clone(target_tz)),
                TimeUnit::Microsecond => convert_local_ntz_to_utc_typed::<
                    $src_ty,
                    TimestampMicrosecondType,
                >(src, &zone, Arc::clone(target_tz)),
                TimeUnit::Nanosecond => convert_local_ntz_to_utc_typed::<
                    $src_ty,
                    TimestampNanosecondType,
                >(src, &zone, Arc::clone(target_tz)),
            }
        };
    }
    match src_unit {
        TimeUnit::Second => dispatch_dst!(TimestampSecondType),
        TimeUnit::Millisecond => dispatch_dst!(TimestampMillisecondType),
        TimeUnit::Microsecond => dispatch_dst!(TimestampMicrosecondType),
        TimeUnit::Nanosecond => dispatch_dst!(TimestampNanosecondType),
    }
}

fn parse_single_timestamp_str_to_utc(
    raw: &str,
    default_zone: &SparkZone,
) -> std::result::Result<DateTime<Utc>, ArrowError> {
    let trimmed = raw.trim_matches(|c| {
        sail_common::utils::string::SPARK_WHITESPACE_OR_ISO_CONTROL_CHARACTERS.contains(c)
    });
    if let Some(date_part) = trimmed.get(..10)
        && let Ok(date) = NaiveDate::parse_from_str(date_part, "%Y-%m-%d")
    {
        if trimmed.len() == 10 {
            let Some(midnight) = date.and_hms_opt(0, 0, 0) else {
                return Err(ArrowError::CastError(format!(
                    "Invalid date '{raw}' for timestamp"
                )));
            };
            return localize_naive_in_spark_zone(default_zone, &midnight);
        }
        if let Some(rest_with_sep) = trimmed.get(10..)
            && rest_with_sep
                .as_bytes()
                .first()
                .is_some_and(|b| matches!(*b, b'T' | b't' | b' '))
            && let Some(time_and_tz) = rest_with_sep.get(1..)
        {
            let parsed_time = NaiveTime::parse_and_remainder(time_and_tz, "%H:%M:%S%.f")
                .or_else(|_| NaiveTime::parse_and_remainder(time_and_tz, "%H:%M"))
                .or_else(|_| NaiveTime::parse_and_remainder(time_and_tz, "%H%M%S%.f"));
            if let Ok((time, remainder)) = parsed_time {
                let naive_dt = date.and_time(time);
                let tz_rem = remainder.trim_ascii();
                if tz_rem.is_empty() {
                    return localize_naive_in_spark_zone(default_zone, &naive_dt);
                }
                if tz_rem.eq_ignore_ascii_case("z") {
                    return Ok(naive_dt.and_utc());
                }
                let explicit_zone = SparkZone::parse(tz_rem).map_err(|_| {
                    ArrowError::CastError(format!(
                        "Cannot parse timezone '{tz_rem}' in timestamp '{raw}'"
                    ))
                })?;
                return localize_naive_in_spark_zone(&explicit_zone, &naive_dt);
            }
        }
    }
    datafusion::arrow::compute::kernels::cast_utils::string_to_datetime(&Utc, trimmed)
}

fn parse_strings_to_utc_typed<'a, DstT: ArrowTimestampType>(
    iter: impl Iterator<Item = Option<&'a str>>,
    len: usize,
    default_zone: &SparkZone,
    target_tz: Arc<str>,
) -> Result<ArrayRef> {
    let mut values = Vec::with_capacity(len);
    let mut valid = Vec::with_capacity(len);
    let mut has_nulls = false;
    for opt in iter {
        match opt {
            None => {
                values.push(DstT::default_value());
                valid.push(false);
                has_nulls = true;
            }
            Some(s) => {
                let utc = parse_single_timestamp_str_to_utc(s, default_zone)?;
                let native = DstT::from_naive_datetime(utc.naive_utc(), None).ok_or_else(|| {
                    ArrowError::CastError(format!(
                        "Timestamp '{s}' ({utc}) out of target unit range"
                    ))
                })?;
                values.push(native);
                valid.push(true);
            }
        }
    }
    let nulls = has_nulls.then(|| NullBuffer::from(valid));
    let arr =
        PrimitiveArray::<DstT>::new(ScalarBuffer::from(values), nulls).with_timezone(target_tz);
    Ok(Arc::new(arr))
}

fn parse_string_array_to_utc_timestamp(
    src: &ArrayRef,
    dst_unit: TimeUnit,
    session_timezone: Option<&str>,
    target_tz: &Arc<str>,
) -> Result<ArrayRef> {
    let default_zone = SparkZone::parse(session_timezone.unwrap_or("UTC"))?;
    macro_rules! parse_with_unit {
        ($iter:expr) => {
            match dst_unit {
                TimeUnit::Second => parse_strings_to_utc_typed::<TimestampSecondType>(
                    $iter,
                    src.len(),
                    &default_zone,
                    Arc::clone(target_tz),
                ),
                TimeUnit::Millisecond => parse_strings_to_utc_typed::<TimestampMillisecondType>(
                    $iter,
                    src.len(),
                    &default_zone,
                    Arc::clone(target_tz),
                ),
                TimeUnit::Microsecond => parse_strings_to_utc_typed::<TimestampMicrosecondType>(
                    $iter,
                    src.len(),
                    &default_zone,
                    Arc::clone(target_tz),
                ),
                TimeUnit::Nanosecond => parse_strings_to_utc_typed::<TimestampNanosecondType>(
                    $iter,
                    src.len(),
                    &default_zone,
                    Arc::clone(target_tz),
                ),
            }
        };
    }
    match src.data_type() {
        DataType::Utf8 => parse_with_unit!(as_string_array(src)?.iter()),
        DataType::LargeUtf8 => parse_with_unit!(as_large_string_array(src)?.iter()),
        DataType::Utf8View => parse_with_unit!(as_string_view_array(src)?.iter()),
        other => plan_err!("Expected string array for timestamp parse, found {other}"),
    }
}

fn convert_date_to_timestamp_typed<DstT: ArrowTimestampType>(
    src: &ArrayRef,
    zone: Option<&SparkZone>,
    target_tz: Option<Arc<str>>,
) -> Result<ArrayRef> {
    let convert_midnight =
        |midnight: NaiveDateTime| -> std::result::Result<DstT::Native, ArrowError> {
            let effective = match zone {
                Some(z) => localize_naive_in_spark_zone(z, &midnight)?.naive_utc(),
                None => midnight,
            };
            DstT::from_naive_datetime(effective, None).ok_or_else(|| {
                ArrowError::CastError(format!(
                    "Date timestamp {effective} out of target unit range"
                ))
            })
        };
    let converted: PrimitiveArray<DstT> = match src.data_type() {
        DataType::Date32 => {
            let arr = src.as_any().downcast_ref::<Date32Array>().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast to Date32Array".to_string())
            })?;
            arr.try_unary(|days| {
                let dt = date32_to_datetime(days).ok_or_else(|| {
                    ArrowError::CastError(format!("Date32 value {days} out of chrono range"))
                })?;
                convert_midnight(dt)
            })?
        }
        DataType::Date64 => {
            let arr = src.as_any().downcast_ref::<Date64Array>().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast to Date64Array".to_string())
            })?;
            arr.try_unary(|ms| {
                let dt = date64_to_datetime(ms)
                    .and_then(|d| d.date().and_hms_opt(0, 0, 0))
                    .ok_or_else(|| {
                        ArrowError::CastError(format!("Date64 value {ms} out of chrono range"))
                    })?;
                convert_midnight(dt)
            })?
        }
        other => return plan_err!("Expected Date32 or Date64 array, found {other}"),
    };
    Ok(Arc::new(converted.with_timezone_opt(target_tz)))
}

fn convert_date_to_timestamp(
    src: &ArrayRef,
    dst_unit: TimeUnit,
    target_tz: Option<&Arc<str>>,
    session_timezone: Option<&str>,
) -> Result<ArrayRef> {
    let parsed_zone = match target_tz {
        Some(_) => {
            let tz_str = session_timezone.unwrap_or("UTC");
            if is_utc_timezone_label(tz_str) {
                None
            } else {
                Some(SparkZone::parse(tz_str)?)
            }
        }
        None => None,
    };
    let tz_clone = target_tz.cloned();
    match dst_unit {
        TimeUnit::Second => convert_date_to_timestamp_typed::<TimestampSecondType>(
            src,
            parsed_zone.as_ref(),
            tz_clone,
        ),
        TimeUnit::Millisecond => convert_date_to_timestamp_typed::<TimestampMillisecondType>(
            src,
            parsed_zone.as_ref(),
            tz_clone,
        ),
        TimeUnit::Microsecond => convert_date_to_timestamp_typed::<TimestampMicrosecondType>(
            src,
            parsed_zone.as_ref(),
            tz_clone,
        ),
        TimeUnit::Nanosecond => convert_date_to_timestamp_typed::<TimestampNanosecondType>(
            src,
            parsed_zone.as_ref(),
            tz_clone,
        ),
    }
}

fn new_safe_null_array(target_field: &Field, len: usize) -> Result<ArrayRef> {
    if crate::variant::is_variant_storage_field(target_field)
        && let DataType::Struct(target_fields) = target_field.data_type()
    {
        let null_utf8 = new_null_array(&DataType::Utf8, len);
        let null_variant = json_to_variant(&null_utf8)?;
        let raw_arr: ArrayRef = Arc::new(null_variant.into_inner());
        return cast_struct_children(
            &raw_arr,
            None,
            target_fields,
            StructFieldMatchMode::ExactName,
            None,
            None,
        );
    }
    new_safe_null_array_for_type(target_field.data_type(), len)
}

fn new_safe_null_array_for_type(data_type: &DataType, len: usize) -> Result<ArrayRef> {
    match data_type {
        DataType::Struct(fields) => {
            let children = fields
                .iter()
                .map(|f| new_safe_null_array(f.as_ref(), len))
                .collect::<Result<Vec<_>>>()?;
            let nulls = (len > 0).then(|| NullBuffer::new_null(len));
            Ok(Arc::new(StructArray::try_new_with_length(
                fields.clone(),
                children,
                nulls,
                len,
            )?))
        }
        DataType::FixedSizeList(field, size) => {
            let stride = usize::try_from(*size).map_err(|_| {
                exec_datafusion_err!("FixedSizeList size {size} cannot be negative")
            })?;
            let child_len = len
                .checked_mul(stride)
                .ok_or_else(|| exec_datafusion_err!("FixedSizeList null array length overflow"))?;
            let values = new_safe_null_array(field.as_ref(), child_len)?;
            let nulls = (len > 0).then(|| NullBuffer::new_null(len));
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                field.clone(),
                *size,
                values,
                nulls,
                len,
            )?))
        }
        DataType::FixedSizeBinary(size) if *size < 0 => {
            plan_err!("FixedSizeBinary size {size} cannot be negative")
        }
        DataType::RunEndEncoded(run_ends, values) => {
            if len == 0 {
                let run_ends_arr: ArrayRef = match run_ends.data_type() {
                    DataType::Int16 => Arc::new(PrimitiveArray::<Int16Type>::from_iter_values([])),
                    DataType::Int32 => Arc::new(PrimitiveArray::<Int32Type>::from_iter_values([])),
                    DataType::Int64 => Arc::new(PrimitiveArray::<Int64Type>::from_iter_values([])),
                    other => return exec_err!("Unsupported RunEndEncoded index type: {other}"),
                };
                let values_arr = new_safe_null_array(values.as_ref(), 0)?;
                let data = ArrayData::builder(data_type.clone())
                    .len(0)
                    .child_data(vec![run_ends_arr.to_data(), values_arr.to_data()])
                    .build()?;
                return Ok(make_array(data));
            }
            let run_ends_arr: ArrayRef = match run_ends.data_type() {
                DataType::Int16 => {
                    let end = i16::try_from(len).map_err(|_| {
                        exec_datafusion_err!("RunEndEncoded length {len} overflows Int16")
                    })?;
                    Arc::new(PrimitiveArray::<Int16Type>::from_iter_values([end]))
                }
                DataType::Int32 => {
                    let end = i32::try_from(len).map_err(|_| {
                        exec_datafusion_err!("RunEndEncoded length {len} overflows Int32")
                    })?;
                    Arc::new(PrimitiveArray::<Int32Type>::from_iter_values([end]))
                }
                DataType::Int64 => {
                    let end = i64::try_from(len).map_err(|_| {
                        exec_datafusion_err!("RunEndEncoded length {len} overflows Int64")
                    })?;
                    Arc::new(PrimitiveArray::<Int64Type>::from_iter_values([end]))
                }
                other => return exec_err!("Unsupported RunEndEncoded index type: {other}"),
            };
            let values_arr = new_safe_null_array(values.as_ref(), 1)?;
            let data = ArrayData::builder(data_type.clone())
                .len(len)
                .child_data(vec![run_ends_arr.to_data(), values_arr.to_data()])
                .build()?;
            Ok(make_array(data))
        }
        DataType::Union(..) => plan_err!("Unsupported container cast involving Union type"),
        _ => Ok(new_null_array(data_type, len)),
    }
}

fn format_uuid_bytes_to_string_array(
    src: &ArrayRef,
    target_type: &DataType,
    parent_nulls: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    let fsb = src
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("Expected FixedSizeBinary(16) for UUID array".to_string())
        })?;
    macro_rules! build_uuid_strings {
        ($builder:expr) => {{
            let mut builder = $builder;
            let mut buf = [0u8; uuid::fmt::Hyphenated::LENGTH];
            for idx in 0..fsb.len() {
                if fsb.is_null(idx) || parent_nulls.is_some_and(|n| n.is_null(idx)) {
                    builder.append_null();
                } else {
                    let parsed = uuid::Uuid::from_slice(fsb.value(idx)).map_err(|e| {
                        DataFusionError::Execution(format!("Invalid UUID bytes: {e}"))
                    })?;
                    builder.append_value(parsed.hyphenated().encode_lower(&mut buf));
                }
            }
            Ok(Arc::new(builder.finish()))
        }};
    }
    match target_type {
        DataType::Utf8 => {
            build_uuid_strings!(StringBuilder::with_capacity(
                fsb.len(),
                fsb.len().saturating_mul(uuid::fmt::Hyphenated::LENGTH),
            ))
        }
        DataType::LargeUtf8 => {
            build_uuid_strings!(LargeStringBuilder::with_capacity(
                fsb.len(),
                fsb.len().saturating_mul(uuid::fmt::Hyphenated::LENGTH),
            ))
        }
        DataType::Utf8View => build_uuid_strings!(StringViewBuilder::with_capacity(fsb.len())),
        other => plan_err!("Unsupported UUID string target type: {other}"),
    }
}

fn build_dictionary_from_keys(keys: &dyn Array, values: ArrayRef) -> Result<ArrayRef> {
    downcast_integer_array! {
        keys => Ok(Arc::new(DictionaryArray::try_new(keys.clone(), values)?)),
        other => exec_err!("Unsupported dictionary key type: {other}"),
    }
}

fn run_end_active_mask<K: RunEndIndexType>(
    run_array: &datafusion::arrow::array::RunArray<K>,
    values_len: usize,
    parent_nulls: Option<&NullBuffer>,
) -> Option<NullBuffer> {
    let mask = parent_nulls.filter(|m| m.null_count() > 0)?;
    let mut active = vec![false; values_len];
    let mut prev_end = 0usize;
    for (run_idx, end_val) in run_array.run_ends().sliced_values().enumerate() {
        let end = end_val.as_usize();
        let has_active_row = (prev_end..end).any(|row| mask.is_valid(row));
        if has_active_row && let Some(slot) = active.get_mut(run_idx) {
            *slot = true;
        }
        prev_end = end;
    }
    Some(NullBuffer::from(active))
}

fn cast_run_end_to_run_end_typed<K: RunEndIndexType>(
    src: &ArrayRef,
    source_run_ends: &Field,
    source_values: &Field,
    target_run_ends: &FieldRef,
    target_values: &FieldRef,
    mode: StructFieldMatchMode,
    session_timezone: Option<&str>,
    parent_nulls: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    let run_array = src.as_run::<K>();
    let values_slice = run_array.values_slice();
    let run_mask = run_end_active_mask(run_array, values_slice.len(), parent_nulls);
    let casted_values = cast_field_recursively_inner(
        &values_slice,
        Some(source_values),
        target_values.as_ref(),
        mode,
        session_timezone,
        run_mask.as_ref(),
    )?;
    let run_ends = run_array.run_ends();
    let raw_run_ends: ArrayRef = if run_ends.offset() == 0 && run_ends.len() == run_ends.max_value()
    {
        Arc::new(PrimitiveArray::<K>::new(run_ends.inner().clone(), None))
    } else {
        Arc::new(PrimitiveArray::<K>::from_iter_values(
            run_ends.sliced_values(),
        ))
    };
    let final_run_ends = if source_run_ends.data_type() == target_run_ends.data_type() {
        raw_run_ends
    } else {
        strict_cast(raw_run_ends.as_ref(), target_run_ends.data_type())?
    };
    let target_dt = DataType::RunEndEncoded(Arc::clone(target_run_ends), Arc::clone(target_values));
    let data = ArrayData::builder(target_dt)
        .len(src.len())
        .child_data(vec![final_run_ends.to_data(), casted_values.to_data()])
        .build()?;
    Ok(make_array(data))
}

fn unpack_and_cast_run_end_typed<K: RunEndIndexType>(
    src: &ArrayRef,
    source_values: &Field,
    target_field: &Field,
    mode: StructFieldMatchMode,
    session_timezone: Option<&str>,
    parent_nulls: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    let run_array = src.as_run::<K>();
    let values_slice = run_array.values_slice();
    let run_mask = run_end_active_mask(run_array, values_slice.len(), parent_nulls);
    let casted_values = cast_field_recursively_inner(
        &values_slice,
        Some(source_values),
        target_field,
        mode,
        session_timezone,
        run_mask.as_ref(),
    )?;
    if src.is_empty() {
        return Ok(casted_values.slice(0, 0));
    }
    let mut indices = Vec::with_capacity(run_array.len());
    let mut prev_end = 0usize;
    for (phys_idx, end) in run_array.run_ends().sliced_values().enumerate() {
        let phys_idx = u32::try_from(phys_idx).map_err(|_| {
            exec_datafusion_err!("RunEndEncoded run count {phys_idx} exceeds u32::MAX")
        })?;
        let end = end.as_usize();
        let run_len = end.checked_sub(prev_end).ok_or_else(|| {
            exec_datafusion_err!("RunEndEncoded run_ends are not monotonic ({end} < {prev_end})")
        })?;
        indices.resize(indices.len().saturating_add(run_len), phys_idx);
        prev_end = end;
    }
    let index_array = UInt32Array::from(indices);
    Ok(take(casted_values.as_ref(), &index_array, None)?)
}

fn cast_struct_children(
    src: &ArrayRef,
    source_field: Option<&Field>,
    target_fields: &Fields,
    mode: StructFieldMatchMode,
    session_timezone: Option<&str>,
    parent_nulls: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    let struct_array = src.as_any().downcast_ref::<StructArray>().ok_or_else(|| {
        DataFusionError::Plan(format!(
            "Expected StructArray when casting to Struct, found {}",
            src.data_type()
        ))
    })?;

    let declared_src_fields = match source_field.map(Field::data_type) {
        Some(DataType::Struct(fields)) if fields.len() == struct_array.num_columns() => {
            Some(fields)
        }
        _ => None,
    };
    let array_fields = struct_array.fields();
    let src_field_at = |idx: usize| -> Option<&Field> {
        declared_src_fields
            .and_then(|f| f.get(idx).map(AsRef::as_ref))
            .or_else(|| array_fields.get(idx).map(AsRef::as_ref))
    };

    let effective_nulls = NullBuffer::union(parent_nulls, struct_array.nulls());
    let all_parent_null = struct_array.is_empty()
        || effective_nulls
            .as_ref()
            .is_some_and(|n| n.null_count() == struct_array.len());
    let mut new_children: Vec<ArrayRef> = Vec::with_capacity(target_fields.len());

    match mode {
        StructFieldMatchMode::Positional => {
            if struct_array.num_columns() != target_fields.len() {
                return plan_err!(
                    "Struct field count mismatch: expected {} fields but found {} fields",
                    target_fields.len(),
                    struct_array.num_columns()
                );
            }
            for (idx, (target_child, child_col)) in
                target_fields.iter().zip(struct_array.columns()).enumerate()
            {
                new_children.push(cast_field_recursively_inner(
                    child_col,
                    src_field_at(idx),
                    target_child.as_ref(),
                    mode,
                    session_timezone,
                    effective_nulls.as_ref(),
                )?);
            }
        }
        StructFieldMatchMode::PositionalPrefix => {
            if struct_array.num_columns() > target_fields.len() {
                return plan_err!(
                    "Struct field count mismatch: expected at most {} fields but found {} fields",
                    target_fields.len(),
                    struct_array.num_columns()
                );
            }
            for (idx, target_child) in target_fields.iter().enumerate() {
                if idx < struct_array.num_columns() {
                    new_children.push(cast_field_recursively_inner(
                        struct_array.column(idx),
                        src_field_at(idx),
                        target_child.as_ref(),
                        mode,
                        session_timezone,
                        effective_nulls.as_ref(),
                    )?);
                } else if target_child.is_nullable()
                    || matches!(target_child.data_type(), DataType::Null)
                    || all_parent_null
                {
                    new_children.push(new_safe_null_array(
                        target_child.as_ref(),
                        struct_array.len(),
                    )?);
                } else {
                    return plan_err!(
                        "Missing required field '{}' in nested struct",
                        target_child.name()
                    );
                }
            }
        }
        StructFieldMatchMode::ExactName | StructFieldMatchMode::ExactNameStrict => {
            for target_child in target_fields.iter() {
                let found = array_fields
                    .iter()
                    .enumerate()
                    .find(|(_, f)| f.name() == target_child.name())
                    .map(|(idx, _)| idx);
                if let Some(idx) = found {
                    new_children.push(cast_field_recursively_inner(
                        struct_array.column(idx),
                        src_field_at(idx),
                        target_child.as_ref(),
                        mode,
                        session_timezone,
                        effective_nulls.as_ref(),
                    )?);
                } else if mode.allows_missing_nullable()
                    && (target_child.is_nullable()
                        || matches!(target_child.data_type(), DataType::Null)
                        || all_parent_null)
                {
                    new_children.push(new_safe_null_array(
                        target_child.as_ref(),
                        struct_array.len(),
                    )?);
                } else {
                    return plan_err!(
                        "Missing required field '{}' in nested struct",
                        target_child.name()
                    );
                }
            }
        }
        StructFieldMatchMode::CaseInsensitiveName
        | StructFieldMatchMode::CaseInsensitiveNameStrict
        | StructFieldMatchMode::SparkCaseInsensitiveName
        | StructFieldMatchMode::SparkCaseInsensitiveNameStrict => {
            let fold: fn(&str) -> String = match mode {
                StructFieldMatchMode::CaseInsensitiveName
                | StructFieldMatchMode::CaseInsensitiveNameStrict => delta_col_key,
                _ => spark_case_insensitive_name_key,
            };
            let src_keys: Vec<Cow<'_, str>> = array_fields
                .iter()
                .map(|f| borrowed_or_folded_key(f.name(), fold))
                .collect();
            for target_child in target_fields.iter() {
                let target_key = borrowed_or_folded_key(target_child.name(), fold);
                let mut matched_idx: Option<usize> = None;
                for (idx, src_key) in src_keys.iter().enumerate() {
                    if src_key.as_ref() == target_key.as_ref() {
                        if matched_idx.is_some() {
                            return plan_err!(
                                "Ambiguous case-insensitive struct field match for '{}'",
                                target_child.name()
                            );
                        }
                        matched_idx = Some(idx);
                    }
                }
                if let Some(idx) = matched_idx {
                    new_children.push(cast_field_recursively_inner(
                        struct_array.column(idx),
                        src_field_at(idx),
                        target_child.as_ref(),
                        mode,
                        session_timezone,
                        effective_nulls.as_ref(),
                    )?);
                } else if mode.allows_missing_nullable()
                    && (target_child.is_nullable()
                        || matches!(target_child.data_type(), DataType::Null)
                        || all_parent_null)
                {
                    new_children.push(new_safe_null_array(
                        target_child.as_ref(),
                        struct_array.len(),
                    )?);
                } else {
                    return plan_err!(
                        "Missing required field '{}' in nested struct",
                        target_child.name()
                    );
                }
            }
        }
    }

    for (target_child, child_array) in target_fields.iter().zip(&new_children) {
        if !target_child.is_nullable()
            && let Some(child_nulls) = child_array.logical_nulls()
            && child_nulls.null_count() > 0
        {
            let has_unmasked_null = match effective_nulls.as_ref() {
                None => true,
                Some(parent_mask) => !parent_mask.contains(&child_nulls),
            };
            if has_unmasked_null {
                return Err(DataFusionError::ArrowError(
                    Box::new(ArrowError::CastError(format!(
                        "Required struct field '{}' contains null values",
                        target_child.name()
                    ))),
                    None,
                ));
            }
        }
    }

    let new_struct = StructArray::try_new_with_length(
        target_fields.clone(),
        new_children,
        effective_nulls,
        struct_array.len(),
    )?;
    Ok(Arc::new(new_struct))
}

fn extract_flat_list_for_cross_cast<'a>(
    src: &'a ArrayRef,
    declared_src_elem: Option<&'a Field>,
    parent_nulls: Option<&NullBuffer>,
) -> Result<(ArrayRef, Vec<i64>, Option<NullBuffer>, &'a Field)> {
    match src.data_type() {
        DataType::List(arr_elem) => {
            let list = src.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast array to ListArray".to_string())
            })?;
            let elem_field = declared_src_elem.unwrap_or(arr_elem.as_ref());
            extract_generic_list_flat(list, elem_field, parent_nulls)
        }
        DataType::LargeList(arr_elem) => {
            let list = src
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Failed to downcast array to LargeListArray".to_string(),
                    )
                })?;
            let elem_field = declared_src_elem.unwrap_or(arr_elem.as_ref());
            extract_generic_list_flat(list, elem_field, parent_nulls)
        }
        DataType::FixedSizeList(arr_elem, size) => {
            let fsl = src
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Failed to downcast array to FixedSizeListArray".to_string(),
                    )
                })?;
            let elem_field = declared_src_elem.unwrap_or(arr_elem.as_ref());
            let effective_nulls = NullBuffer::union(parent_nulls, fsl.nulls());
            let stride = usize::try_from(*size).map_err(|_| {
                exec_datafusion_err!("FixedSizeList size {size} cannot be negative")
            })?;
            let len = fsl.len();
            if stride == 0 {
                return Ok((
                    fsl.values().slice(0, 0),
                    vec![0_i64; len.saturating_add(1)],
                    effective_nulls,
                    elem_field,
                ));
            }
            let null_count = effective_nulls.as_ref().map_or(0, NullBuffer::null_count);
            if null_count == 0 {
                let mut offsets = Vec::with_capacity(len.saturating_add(1));
                for i in 0..=len {
                    let prod = i.checked_mul(stride).ok_or_else(|| {
                        exec_datafusion_err!("FixedSizeList offset overflow at row {i}")
                    })?;
                    let off = i64::try_from(prod).map_err(|_| {
                        exec_datafusion_err!("FixedSizeList offset {prod} exceeds i64::MAX")
                    })?;
                    offsets.push(off);
                }
                let total_elems = len
                    .checked_mul(stride)
                    .ok_or_else(|| exec_datafusion_err!("FixedSizeList total length overflow"))?;
                let flat = if fsl.values().len() == total_elems {
                    Arc::clone(fsl.values())
                } else {
                    fsl.values().slice(0, total_elems)
                };
                return Ok((flat, offsets, None, elem_field));
            }
            let mut offsets = Vec::with_capacity(len.saturating_add(1));
            let mut slices: Vec<ArrayRef> = Vec::with_capacity(len.saturating_sub(null_count));
            let mut acc = 0usize;
            offsets.push(0_i64);
            for i in 0..len {
                if effective_nulls.as_ref().is_none_or(|n| n.is_valid(i)) {
                    let row_start = i.checked_mul(stride).ok_or_else(|| {
                        exec_datafusion_err!("FixedSizeList offset overflow at row {i}")
                    })?;
                    acc = acc.checked_add(stride).ok_or_else(|| {
                        exec_datafusion_err!("FixedSizeList accumulated offset overflow")
                    })?;
                    slices.push(fsl.values().slice(row_start, stride));
                }
                let off_i64 = i64::try_from(acc).map_err(|_| {
                    exec_datafusion_err!("FixedSizeList offset {acc} exceeds i64::MAX")
                })?;
                offsets.push(off_i64);
            }
            let flat = concat_slices_or_empty(slices, elem_field.data_type())?;
            Ok((flat, offsets, effective_nulls, elem_field))
        }
        DataType::ListView(arr_elem) => {
            let lv = src
                .as_any()
                .downcast_ref::<ListViewArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Failed to downcast array to ListViewArray".to_string(),
                    )
                })?;
            let elem_field = declared_src_elem.unwrap_or(arr_elem.as_ref());
            extract_list_view_flat(lv, elem_field, parent_nulls)
        }
        DataType::LargeListView(arr_elem) => {
            let lv = src
                .as_any()
                .downcast_ref::<LargeListViewArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Failed to downcast array to LargeListViewArray".to_string(),
                    )
                })?;
            let elem_field = declared_src_elem.unwrap_or(arr_elem.as_ref());
            extract_list_view_flat(lv, elem_field, parent_nulls)
        }
        other => plan_err!("Unsupported list source type: {other}"),
    }
}

fn concat_slices_or_empty(slices: Vec<ArrayRef>, data_type: &DataType) -> Result<ArrayRef> {
    if slices.is_empty() {
        return Ok(new_empty_array(data_type));
    }
    if let [single] = slices.as_slice() {
        return Ok(Arc::clone(single));
    }
    let refs: Vec<&dyn Array> = slices.iter().map(AsRef::as_ref).collect();
    Ok(concat(&refs)?)
}

fn extract_generic_list_flat<'a, O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    elem_field: &'a Field,
    parent_nulls: Option<&NullBuffer>,
) -> Result<(ArrayRef, Vec<i64>, Option<NullBuffer>, &'a Field)> {
    let effective_nulls = NullBuffer::union(parent_nulls, list.nulls());
    let (prepared_values, prepared_offsets) =
        crate::schema_evolution::prepare_list_values_and_offsets(
            list.offsets(),
            list.values(),
            effective_nulls.as_ref(),
            true,
        )?;
    if prepared_offsets.is_empty() {
        return Ok((
            prepared_values,
            vec![0_i64; list.len().saturating_add(1)],
            effective_nulls,
            elem_field,
        ));
    }
    let mut i64_offsets = Vec::with_capacity(prepared_offsets.len());
    for &off in prepared_offsets.iter() {
        let u = off
            .to_usize()
            .ok_or_else(|| exec_datafusion_err!("Negative List offset {off:?}"))?;
        let v = i64::try_from(u)
            .map_err(|_| exec_datafusion_err!("List offset {u} exceeds i64::MAX"))?;
        i64_offsets.push(v);
    }
    Ok((prepared_values, i64_offsets, effective_nulls, elem_field))
}

fn extract_list_view_flat<'a, O: OffsetSizeTrait>(
    lv: &GenericListViewArray<O>,
    elem_field: &'a Field,
    parent_nulls: Option<&NullBuffer>,
) -> Result<(ArrayRef, Vec<i64>, Option<NullBuffer>, &'a Field)> {
    let effective_nulls = NullBuffer::union(parent_nulls, lv.nulls());
    let len = lv.len();
    let values = lv.values();
    let raw_offsets = lv.value_offsets();
    let raw_sizes = lv.value_sizes();
    let mut offsets = Vec::with_capacity(len.saturating_add(1));
    let mut slices: Vec<ArrayRef> = Vec::new();
    let mut acc = 0usize;
    offsets.push(0_i64);
    for i in 0..len {
        if effective_nulls.as_ref().is_none_or(|n| n.is_valid(i)) {
            let Some(&raw_off) = raw_offsets.get(i) else {
                return exec_err!("ListView missing offset at row {i}");
            };
            let Some(&raw_size) = raw_sizes.get(i) else {
                return exec_err!("ListView missing size at row {i}");
            };
            let start = raw_off
                .to_usize()
                .ok_or_else(|| exec_datafusion_err!("Negative ListView offset at row {i}"))?;
            let row_len = raw_size
                .to_usize()
                .ok_or_else(|| exec_datafusion_err!("Negative ListView size at row {i}"))?;
            let end = start.checked_add(row_len).ok_or_else(|| {
                exec_datafusion_err!("ListView offset + size overflow at row {i}")
            })?;
            if end > values.len() {
                return exec_err!(
                    "ListView slice {start}..{end} exceeds values length {}",
                    values.len()
                );
            }
            if row_len > 0 {
                acc = acc
                    .checked_add(row_len)
                    .ok_or_else(|| exec_datafusion_err!("ListView accumulated offset overflow"))?;
                slices.push(values.slice(start, row_len));
            }
        }
        let off_i64 = i64::try_from(acc)
            .map_err(|_| exec_datafusion_err!("ListView offset {acc} exceeds i64::MAX"))?;
        offsets.push(off_i64);
    }
    let flat = concat_slices_or_empty(slices, elem_field.data_type())?;
    Ok((flat, offsets, effective_nulls, elem_field))
}

fn validate_non_nullable_child(
    child_array: &ArrayRef,
    child_field: &Field,
    mask: Option<&NullBuffer>,
) -> Result<()> {
    if !child_field.is_nullable()
        && let Some(child_nulls) = child_array.logical_nulls()
        && child_nulls.null_count() > 0
    {
        let unmasked = match mask {
            None => true,
            Some(m) => !m.contains(&child_nulls),
        };
        if unmasked {
            return Err(DataFusionError::ArrowError(
                Box::new(ArrowError::CastError(format!(
                    "Required field '{}' contains null values",
                    child_field.name()
                ))),
                None,
            ));
        }
    }
    Ok(())
}

pub fn cast_field_recursively_with_tz(
    src: &ArrayRef,
    source_field: Option<&Field>,
    target_field: &Field,
    mode: StructFieldMatchMode,
    session_timezone: Option<&str>,
) -> Result<ArrayRef> {
    cast_field_recursively_inner(
        src,
        source_field,
        target_field,
        mode,
        session_timezone,
        None,
    )
}

fn cast_field_recursively_inner(
    src: &ArrayRef,
    source_field: Option<&Field>,
    target_field: &Field,
    mode: StructFieldMatchMode,
    session_timezone: Option<&str>,
    parent_nulls: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    if !src.is_empty()
        && parent_nulls.is_some_and(|n| n.null_count() == n.len())
        && target_field.data_type() != &DataType::Null
    {
        return new_safe_null_array(target_field, src.len());
    }

    // Step 1: Untyped Null source.
    if src.data_type() == &DataType::Null {
        if target_field.data_type() == &DataType::Null {
            return Ok(Arc::clone(src));
        }
        return new_safe_null_array(target_field, src.len());
    }

    // Step 2: Dictionary & RunEndEncoded unpacking / recursion (runs before VARIANT / UUID leaf
    // gates so dictionary- or REE-encoded Variant and UUID columns unwrap cleanly).
    match (src.data_type(), target_field.data_type()) {
        (DataType::Dictionary(sk, sv), DataType::Dictionary(tk, tv)) => {
            let dict = src.as_any_dictionary();
            let active_mask = crate::schema_evolution::dictionary_active_mask_dynamic(
                src.as_ref(),
                parent_nulls,
            )?;
            let src_val_field = source_field.map(|f| {
                f.clone()
                    .with_data_type(sv.as_ref().clone())
                    .with_nullable(true)
            });
            let dst_val_field = target_field.clone().with_data_type(tv.as_ref().clone());
            let casted_values = cast_field_recursively_inner(
                dict.values(),
                src_val_field.as_ref(),
                &dst_val_field,
                mode,
                session_timezone,
                Some(&active_mask),
            )?;
            if sk == tk {
                return Ok(dict.with_values(casted_values));
            }
            let masked_keys = mask_inactive_rows(
                &Arc::new(dict.keys().slice(0, dict.keys().len())),
                parent_nulls,
            )?;
            let casted_keys = strict_cast(masked_keys.as_ref(), tk.as_ref())?;
            return build_dictionary_from_keys(casted_keys.as_ref(), casted_values);
        }
        (DataType::Dictionary(_, sv), _) => {
            let dict = src.as_any_dictionary();
            let keys = dict.keys();
            if keys.is_empty() {
                return Ok(new_empty_array(target_field.data_type()));
            }
            if keys.null_count() == keys.len() {
                return new_safe_null_array(target_field, keys.len());
            }
            let active_mask = crate::schema_evolution::dictionary_active_mask_dynamic(
                src.as_ref(),
                parent_nulls,
            )?;
            if active_mask.null_count() == active_mask.len() {
                return new_safe_null_array(target_field, keys.len());
            }
            let src_val_field = source_field.map(|f| {
                f.clone()
                    .with_data_type(sv.as_ref().clone())
                    .with_nullable(true)
            });
            let casted_values = cast_field_recursively_inner(
                dict.values(),
                src_val_field.as_ref(),
                target_field,
                mode,
                session_timezone,
                Some(&active_mask),
            )?;
            if keys.null_count() > 0
                && matches!(
                    target_field.data_type(),
                    DataType::Union(_, _) | DataType::RunEndEncoded(_, _)
                )
                && let Some(mask) = parent_nulls
                && keys.nulls().is_some_and(|kn| mask.contains(kn))
            {
                let filled_keys =
                    crate::schema_evolution::fill_null_dictionary_keys_with_zero(keys)?;
                return Ok(take(casted_values.as_ref(), filled_keys.as_ref(), None)?);
            }
            return Ok(take(casted_values.as_ref(), keys, None)?);
        }
        (_, DataType::Dictionary(_, tv)) => {
            let dst_val_field = target_field.clone().with_data_type(tv.as_ref().clone());
            let casted = cast_field_recursively_inner(
                src,
                source_field,
                &dst_val_field,
                mode,
                session_timezone,
                parent_nulls,
            )?;
            return strict_cast(casted.as_ref(), target_field.data_type());
        }
        (DataType::RunEndEncoded(sr, sv), DataType::RunEndEncoded(tr, tv)) => {
            return match sr.data_type() {
                DataType::Int16 => cast_run_end_to_run_end_typed::<Int16Type>(
                    src,
                    sr.as_ref(),
                    sv.as_ref(),
                    tr,
                    tv,
                    mode,
                    session_timezone,
                    parent_nulls,
                ),
                DataType::Int32 => cast_run_end_to_run_end_typed::<Int32Type>(
                    src,
                    sr.as_ref(),
                    sv.as_ref(),
                    tr,
                    tv,
                    mode,
                    session_timezone,
                    parent_nulls,
                ),
                DataType::Int64 => cast_run_end_to_run_end_typed::<Int64Type>(
                    src,
                    sr.as_ref(),
                    sv.as_ref(),
                    tr,
                    tv,
                    mode,
                    session_timezone,
                    parent_nulls,
                ),
                other => exec_err!("Unsupported RunEndEncoded index type: {other}"),
            };
        }
        (DataType::RunEndEncoded(sr, sv), _) => {
            let effective_src_val = match source_field {
                Some(f) if sv.metadata().is_empty() && !f.metadata().is_empty() => f
                    .clone()
                    .with_data_type(sv.data_type().clone())
                    .with_nullable(sv.is_nullable()),
                _ => sv.as_ref().clone(),
            };
            return match sr.data_type() {
                DataType::Int16 => unpack_and_cast_run_end_typed::<Int16Type>(
                    src,
                    &effective_src_val,
                    target_field,
                    mode,
                    session_timezone,
                    parent_nulls,
                ),
                DataType::Int32 => unpack_and_cast_run_end_typed::<Int32Type>(
                    src,
                    &effective_src_val,
                    target_field,
                    mode,
                    session_timezone,
                    parent_nulls,
                ),
                DataType::Int64 => unpack_and_cast_run_end_typed::<Int64Type>(
                    src,
                    &effective_src_val,
                    target_field,
                    mode,
                    session_timezone,
                    parent_nulls,
                ),
                other => exec_err!("Unsupported RunEndEncoded index type: {other}"),
            };
        }
        (_, DataType::RunEndEncoded(_, tv)) => {
            let casted = cast_field_recursively_inner(
                src,
                source_field,
                tv.as_ref(),
                mode,
                session_timezone,
                parent_nulls,
            )?;
            return strict_cast(casted.as_ref(), target_field.data_type());
        }
        _ => {}
    }

    // Step 3: VARIANT atomic leaf gate.
    let src_is_variant = source_field.map_or_else(
        || crate::variant::is_marked_variant_storage_type(src.data_type()),
        crate::variant::is_variant_storage_field,
    );
    let dst_is_variant = crate::variant::is_variant_storage_field(target_field);
    if src_is_variant && dst_is_variant {
        if src.data_type() == target_field.data_type() {
            return Ok(Arc::clone(src));
        }
        let DataType::Struct(target_fields) = target_field.data_type() else {
            return plan_err!(
                "VARIANT target field '{}' must have Struct storage type",
                target_field.name()
            );
        };
        if crate::variant::is_shredded_variant_storage_type(src.data_type()) {
            let variant = VariantArray::try_new(src.as_ref())?;
            let unshredded = unshred_variant(&variant)?;
            let unshredded_arr: ArrayRef = Arc::new(unshredded.into_inner());
            if unshredded_arr.data_type() == target_field.data_type() {
                return Ok(unshredded_arr);
            }
            return cast_struct_children(
                &unshredded_arr,
                None,
                target_fields,
                StructFieldMatchMode::ExactName,
                session_timezone,
                parent_nulls,
            );
        }
        return cast_struct_children(
            src,
            source_field,
            target_fields,
            StructFieldMatchMode::ExactName,
            session_timezone,
            parent_nulls,
        );
    }
    if src_is_variant != dst_is_variant {
        return plan_err!(
            "Cannot cast between VARIANT and non-VARIANT field '{}'",
            target_field.name()
        );
    }

    // Step 4: UUID leaf gate.
    if crate::uuid::is_uuid_field(target_field) {
        return crate::uuid::convert_uuid_array_with_nulls(src, target_field, false, parent_nulls);
    }
    if source_field.is_some_and(crate::uuid::is_uuid_field)
        && src.data_type() == &DataType::FixedSizeBinary(16)
        && matches!(
            target_field.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
    {
        return format_uuid_bytes_to_string_array(src, target_field.data_type(), parent_nulls);
    }

    // Fast path for identical leaf non-nested types when no nested nullability/UUID/Variant check applies.
    if src.data_type() == target_field.data_type() && !src.data_type().is_nested() {
        return Ok(Arc::clone(src));
    }

    // Step 5: Timestamp & Date timezone / session wall-clock conversion.
    match (src.data_type(), target_field.data_type()) {
        (DataType::Timestamp(u1, Some(tz1)), DataType::Timestamp(u2, Some(tz2))) => {
            let masked = mask_inactive_rows(src, parent_nulls)?;
            let scaled = if u1 == u2 {
                masked
            } else {
                strict_cast(
                    masked.as_ref(),
                    &DataType::Timestamp(*u2, Some(Arc::clone(tz1))),
                )?
            };
            return if tz1 == tz2 {
                Ok(scaled)
            } else {
                adjust_timestamp_timezone_by_unit(&scaled, *u2, Some(Arc::clone(tz2)))
            };
        }
        (DataType::Timestamp(u1, Some(_)), DataType::Timestamp(u2, None)) => {
            let masked = mask_inactive_rows(src, parent_nulls)?;
            return convert_utc_timestamp_to_local_ntz(&masked, *u1, *u2, session_timezone);
        }
        (DataType::Timestamp(u1, None), DataType::Timestamp(u2, Some(target_tz))) => {
            let masked = mask_inactive_rows(src, parent_nulls)?;
            return convert_local_ntz_to_utc_timestamp(
                &masked,
                *u1,
                *u2,
                session_timezone,
                target_tz,
            );
        }
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Timestamp(u2, Some(target_tz)),
        ) => {
            let masked = mask_inactive_rows(src, parent_nulls)?;
            return parse_string_array_to_utc_timestamp(&masked, *u2, session_timezone, target_tz);
        }
        (DataType::Date32 | DataType::Date64, DataType::Timestamp(u2, tz_opt)) => {
            let masked = mask_inactive_rows(src, parent_nulls)?;
            return convert_date_to_timestamp(&masked, *u2, tz_opt.as_ref(), session_timezone);
        }
        _ => {}
    }

    // Step 6..9: Nested containers & leaf primitives.
    let declared_src_elem = match source_field.map(Field::data_type) {
        Some(
            DataType::List(elem)
            | DataType::LargeList(elem)
            | DataType::FixedSizeList(elem, _)
            | DataType::ListView(elem)
            | DataType::LargeListView(elem),
        ) => Some(elem.as_ref()),
        _ => None,
    };

    match (src.data_type(), target_field.data_type()) {
        // Step 6: Struct recursion & 0-field row-count preservation.
        (DataType::Struct(_), DataType::Struct(target_fields)) => cast_struct_children(
            src,
            source_field,
            target_fields,
            mode,
            session_timezone,
            parent_nulls,
        ),
        // Step 7: All 5 List variants & all cross-list combinations.
        (DataType::List(sf), DataType::List(tf)) => {
            let list_array = src.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast array to ListArray".to_string())
            })?;
            let effective_nulls = NullBuffer::union(parent_nulls, list_array.nulls());
            let (prepared_values, prepared_offsets) =
                crate::schema_evolution::prepare_list_values_and_offsets(
                    list_array.offsets(),
                    list_array.values(),
                    effective_nulls.as_ref(),
                    true,
                )?;
            let elem_field = declared_src_elem.unwrap_or(sf.as_ref());
            let values = cast_field_recursively_inner(
                &prepared_values,
                Some(elem_field),
                tf.as_ref(),
                mode,
                session_timezone,
                None,
            )?;
            validate_non_nullable_child(&values, tf.as_ref(), None)?;
            Ok(Arc::new(ListArray::try_new(
                tf.clone(),
                prepared_offsets,
                values,
                effective_nulls,
            )?))
        }
        (DataType::LargeList(sf), DataType::LargeList(tf)) => {
            let list_array = src
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Failed to downcast array to LargeListArray".to_string(),
                    )
                })?;
            let effective_nulls = NullBuffer::union(parent_nulls, list_array.nulls());
            let (prepared_values, prepared_offsets) =
                crate::schema_evolution::prepare_list_values_and_offsets(
                    list_array.offsets(),
                    list_array.values(),
                    effective_nulls.as_ref(),
                    true,
                )?;
            let elem_field = declared_src_elem.unwrap_or(sf.as_ref());
            let values = cast_field_recursively_inner(
                &prepared_values,
                Some(elem_field),
                tf.as_ref(),
                mode,
                session_timezone,
                None,
            )?;
            validate_non_nullable_child(&values, tf.as_ref(), None)?;
            Ok(Arc::new(LargeListArray::try_new(
                tf.clone(),
                prepared_offsets,
                values,
                effective_nulls,
            )?))
        }
        (DataType::FixedSizeList(sf, sn), DataType::FixedSizeList(tf, tn)) => {
            if sn != tn {
                return plan_err!(
                    "FixedSizeList length mismatch: cannot cast size {sn} to size {tn}"
                );
            }
            let stride = usize::try_from(*tn)
                .map_err(|_| exec_datafusion_err!("FixedSizeList size {tn} cannot be negative"))?;
            let fsl = src
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Failed to downcast array to FixedSizeListArray".to_string(),
                    )
                })?;
            let effective_nulls = NullBuffer::union(parent_nulls, fsl.nulls());
            let expanded_nulls = effective_nulls.as_ref().map(|n| n.expand(stride));
            let elem_field = declared_src_elem.unwrap_or(sf.as_ref());
            let new_values = cast_field_recursively_inner(
                fsl.values(),
                Some(elem_field),
                tf.as_ref(),
                mode,
                session_timezone,
                expanded_nulls.as_ref(),
            )?;
            validate_non_nullable_child(&new_values, tf.as_ref(), expanded_nulls.as_ref())?;
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                tf.clone(),
                *tn,
                new_values,
                effective_nulls,
                fsl.len(),
            )?))
        }
        (DataType::ListView(sf), DataType::ListView(tf)) => {
            let lv = src
                .as_any()
                .downcast_ref::<ListViewArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Failed to downcast array to ListViewArray".to_string(),
                    )
                })?;
            let effective_nulls = NullBuffer::union(parent_nulls, lv.nulls());
            let (prepared_values, prepared_offsets, prepared_sizes) =
                crate::schema_evolution::prepare_list_view_values_and_offsets(
                    lv.offsets(),
                    lv.sizes(),
                    lv.values(),
                    effective_nulls.as_ref(),
                    true,
                )?;
            let elem_field = declared_src_elem.unwrap_or(sf.as_ref());
            let new_values = cast_field_recursively_inner(
                &prepared_values,
                Some(elem_field),
                tf.as_ref(),
                mode,
                session_timezone,
                None,
            )?;
            validate_non_nullable_child(&new_values, tf.as_ref(), None)?;
            Ok(Arc::new(ListViewArray::try_new(
                tf.clone(),
                prepared_offsets,
                prepared_sizes,
                new_values,
                effective_nulls,
            )?))
        }
        (DataType::LargeListView(sf), DataType::LargeListView(tf)) => {
            let lv = src
                .as_any()
                .downcast_ref::<LargeListViewArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Failed to downcast array to LargeListViewArray".to_string(),
                    )
                })?;
            let effective_nulls = NullBuffer::union(parent_nulls, lv.nulls());
            let (prepared_values, prepared_offsets, prepared_sizes) =
                crate::schema_evolution::prepare_list_view_values_and_offsets(
                    lv.offsets(),
                    lv.sizes(),
                    lv.values(),
                    effective_nulls.as_ref(),
                    true,
                )?;
            let elem_field = declared_src_elem.unwrap_or(sf.as_ref());
            let new_values = cast_field_recursively_inner(
                &prepared_values,
                Some(elem_field),
                tf.as_ref(),
                mode,
                session_timezone,
                None,
            )?;
            validate_non_nullable_child(&new_values, tf.as_ref(), None)?;
            Ok(Arc::new(LargeListViewArray::try_new(
                tf.clone(),
                prepared_offsets,
                prepared_sizes,
                new_values,
                effective_nulls,
            )?))
        }
        (
            DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_),
            DataType::List(tf),
        ) => {
            let (flat_values, i64_offsets, nulls, elem_field) =
                extract_flat_list_for_cross_cast(src, declared_src_elem, parent_nulls)?;
            let casted_values = cast_field_recursively_inner(
                &flat_values,
                Some(elem_field),
                tf.as_ref(),
                mode,
                session_timezone,
                None,
            )?;
            validate_non_nullable_child(&casted_values, tf.as_ref(), None)?;
            let i32_offsets = i64_offsets
                .into_iter()
                .map(|off| {
                    i32::try_from(off).map_err(|_| {
                        DataFusionError::ArrowError(
                            Box::new(ArrowError::CastError(format!(
                                "List offset {off} exceeds i32::MAX"
                            ))),
                            None,
                        )
                    })
                })
                .collect::<Result<Vec<i32>>>()?;
            Ok(Arc::new(ListArray::try_new(
                tf.clone(),
                OffsetBuffer::new(ScalarBuffer::from(i32_offsets)),
                casted_values,
                nulls,
            )?))
        }
        (
            DataType::List(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_),
            DataType::LargeList(tf),
        ) => {
            let (flat_values, i64_offsets, nulls, elem_field) =
                extract_flat_list_for_cross_cast(src, declared_src_elem, parent_nulls)?;
            let casted_values = cast_field_recursively_inner(
                &flat_values,
                Some(elem_field),
                tf.as_ref(),
                mode,
                session_timezone,
                None,
            )?;
            validate_non_nullable_child(&casted_values, tf.as_ref(), None)?;
            Ok(Arc::new(LargeListArray::try_new(
                tf.clone(),
                OffsetBuffer::new(ScalarBuffer::from(i64_offsets)),
                casted_values,
                nulls,
            )?))
        }
        (
            DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::LargeListView(_),
            DataType::ListView(tf),
        ) => {
            let (flat_values, i64_offsets, nulls, elem_field) =
                extract_flat_list_for_cross_cast(src, declared_src_elem, parent_nulls)?;
            let casted_values = cast_field_recursively_inner(
                &flat_values,
                Some(elem_field),
                tf.as_ref(),
                mode,
                session_timezone,
                None,
            )?;
            validate_non_nullable_child(&casted_values, tf.as_ref(), None)?;
            let mut offsets = Vec::with_capacity(src.len());
            let mut sizes = Vec::with_capacity(src.len());
            for window in i64_offsets.windows(2) {
                let Some(&start_i64) = window.first() else {
                    continue;
                };
                let Some(&end_i64) = window.get(1) else {
                    continue;
                };
                let off = i32::try_from(start_i64).map_err(|_| {
                    DataFusionError::ArrowError(
                        Box::new(ArrowError::CastError(format!(
                            "ListView offset {start_i64} exceeds i32::MAX"
                        ))),
                        None,
                    )
                })?;
                let sz = i32::try_from(end_i64.saturating_sub(start_i64)).map_err(|_| {
                    DataFusionError::ArrowError(
                        Box::new(ArrowError::CastError(format!(
                            "ListView size {} exceeds i32::MAX",
                            end_i64.saturating_sub(start_i64)
                        ))),
                        None,
                    )
                })?;
                offsets.push(off);
                sizes.push(sz);
            }
            Ok(Arc::new(ListViewArray::try_new(
                tf.clone(),
                ScalarBuffer::from(offsets),
                ScalarBuffer::from(sizes),
                casted_values,
                nulls,
            )?))
        }
        (
            DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_),
            DataType::LargeListView(tf),
        ) => {
            let (flat_values, i64_offsets, nulls, elem_field) =
                extract_flat_list_for_cross_cast(src, declared_src_elem, parent_nulls)?;
            let casted_values = cast_field_recursively_inner(
                &flat_values,
                Some(elem_field),
                tf.as_ref(),
                mode,
                session_timezone,
                None,
            )?;
            validate_non_nullable_child(&casted_values, tf.as_ref(), None)?;
            let mut offsets = Vec::with_capacity(src.len());
            let mut sizes = Vec::with_capacity(src.len());
            for window in i64_offsets.windows(2) {
                let Some(&start_i64) = window.first() else {
                    continue;
                };
                let Some(&end_i64) = window.get(1) else {
                    continue;
                };
                offsets.push(start_i64);
                sizes.push(end_i64.saturating_sub(start_i64));
            }
            Ok(Arc::new(LargeListViewArray::try_new(
                tf.clone(),
                ScalarBuffer::from(offsets),
                ScalarBuffer::from(sizes),
                casted_values,
                nulls,
            )?))
        }
        (
            DataType::List(_)
            | DataType::LargeList(_)
            | DataType::ListView(_)
            | DataType::LargeListView(_),
            DataType::FixedSizeList(tf, target_len),
        ) => {
            let stride = usize::try_from(*target_len).map_err(|_| {
                exec_datafusion_err!("FixedSizeList size {target_len} cannot be negative")
            })?;
            let stride_i64 = i64::from(*target_len);
            let (flat_values, i64_offsets, nulls, elem_field) =
                extract_flat_list_for_cross_cast(src, declared_src_elem, parent_nulls)?;
            for (row, window) in i64_offsets.windows(2).enumerate() {
                if nulls.as_ref().is_some_and(|n| n.is_null(row)) {
                    continue;
                }
                let start = window.first().copied().unwrap_or(0);
                let end = window.get(1).copied().unwrap_or(start);
                let row_len = end.saturating_sub(start);
                if row_len != stride_i64 {
                    return Err(DataFusionError::ArrowError(
                        Box::new(ArrowError::CastError(format!(
                            "Cannot cast list of length {row_len} at row {row} to FixedSizeList of size {target_len}"
                        ))),
                        None,
                    ));
                }
            }
            let casted_active = cast_field_recursively_inner(
                &flat_values,
                Some(elem_field),
                tf.as_ref(),
                mode,
                session_timezone,
                None,
            )?;
            validate_non_nullable_child(&casted_active, tf.as_ref(), None)?;
            let final_values = if stride == 0 {
                new_empty_array(tf.data_type())
            } else if let Some(ref null_buf) = nulls
                && null_buf.null_count() > 0
            {
                let mut pieces: Vec<ArrayRef> = Vec::new();
                let mut active_cursor = 0usize;
                let mut row = 0usize;
                while row < src.len() {
                    if null_buf.is_null(row) {
                        let start_null = row;
                        while row < src.len() && null_buf.is_null(row) {
                            row += 1;
                        }
                        let pad_len = (row - start_null).checked_mul(stride).ok_or_else(|| {
                            exec_datafusion_err!("FixedSizeList padding length overflow")
                        })?;
                        pieces.push(new_safe_null_array(tf.as_ref(), pad_len)?);
                    } else {
                        let start_valid = row;
                        while row < src.len() && null_buf.is_valid(row) {
                            row += 1;
                        }
                        let chunk_len =
                            (row - start_valid).checked_mul(stride).ok_or_else(|| {
                                exec_datafusion_err!("FixedSizeList active slice length overflow")
                            })?;
                        pieces.push(casted_active.slice(active_cursor, chunk_len));
                        active_cursor += chunk_len;
                    }
                }
                concat_slices_or_empty(pieces, tf.data_type())?
            } else {
                casted_active
            };
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                tf.clone(),
                *target_len,
                final_values,
                nulls,
                src.len(),
            )?))
        }
        // Step 8: Positional MapArray (compacting sliced or null-masked entries).
        (DataType::Map(src_entries, _), DataType::Map(dst_entries, dst_sorted)) => {
            let map_array = src.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Expected MapArray when casting to Map, found {}",
                    src.data_type()
                ))
            })?;
            let DataType::Struct(dst_kv) = dst_entries.data_type() else {
                return plan_err!("Map entries field must have Struct data type");
            };
            let [dst_key_field, dst_val_field] = dst_kv.as_ref() else {
                return plan_err!("Map entries must have 2 fields");
            };
            let effective_src_entries = match source_field.map(Field::data_type) {
                Some(DataType::Map(decl_entries, _)) => decl_entries,
                _ => src_entries,
            };
            let DataType::Struct(src_kv) = effective_src_entries.data_type() else {
                return plan_err!("Source Map entries field must have Struct data type");
            };
            let [src_key_field, src_val_field] = src_kv.as_ref() else {
                return plan_err!("Source Map entries must have 2 fields");
            };
            if map_array.entries().num_columns() != 2 {
                return plan_err!("Map entries StructArray must have 2 columns");
            }
            let effective_nulls = NullBuffer::union(parent_nulls, map_array.nulls());
            let entries_ref: ArrayRef = Arc::new(map_array.entries().clone());
            let (prepared_entries_ref, prepared_offsets) =
                crate::schema_evolution::prepare_list_values_and_offsets(
                    map_array.offsets(),
                    &entries_ref,
                    effective_nulls.as_ref(),
                    true,
                )?;
            let prepared_entries = prepared_entries_ref
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Expected StructArray for Map entries".to_string())
                })?;
            let new_keys = cast_field_recursively_inner(
                prepared_entries.column(0),
                Some(src_key_field.as_ref()),
                dst_key_field.as_ref(),
                mode,
                session_timezone,
                None,
            )?;
            validate_non_nullable_child(&new_keys, dst_key_field.as_ref(), None)?;
            let new_vals = cast_field_recursively_inner(
                prepared_entries.column(1),
                Some(src_val_field.as_ref()),
                dst_val_field.as_ref(),
                mode,
                session_timezone,
                None,
            )?;
            validate_non_nullable_child(&new_vals, dst_val_field.as_ref(), None)?;
            let new_entries = StructArray::try_new_with_length(
                dst_kv.clone(),
                vec![new_keys, new_vals],
                None,
                prepared_entries.len(),
            )?;
            Ok(Arc::new(MapArray::try_new(
                dst_entries.clone(),
                prepared_offsets,
                new_entries,
                effective_nulls,
                *dst_sorted,
            )?))
        }
        // Step 9: Union & leaf primitives.
        (DataType::Union(..), _) | (_, DataType::Union(..)) => {
            if src.data_type() == target_field.data_type() {
                Ok(Arc::clone(src))
            } else {
                plan_err!("Unsupported container cast involving Union type")
            }
        }
        _ => {
            let masked = mask_inactive_rows(src, parent_nulls)?;
            strict_cast(masked.as_ref(), target_field.data_type())
        }
    }
}

pub fn cast_field_recursively(
    src: &ArrayRef,
    source_field: Option<&Field>,
    target_field: &Field,
    mode: StructFieldMatchMode,
) -> Result<ArrayRef> {
    cast_field_recursively_with_tz(src, source_field, target_field, mode, None)
}

pub fn cast_array_recursively(src: &ArrayRef, target_type: &DataType) -> Result<ArrayRef> {
    let target_field = Field::new("", target_type.clone(), true);
    cast_field_recursively(src, None, &target_field, StructFieldMatchMode::ExactName)
}

pub fn cast_array_case_insensitive_recursively(
    src: &ArrayRef,
    target_type: &DataType,
) -> Result<ArrayRef> {
    let target_field = Field::new("", target_type.clone(), true);
    cast_field_recursively(
        src,
        None,
        &target_field,
        StructFieldMatchMode::CaseInsensitiveName,
    )
}

pub fn cast_array_positionally_recursively(
    src: &ArrayRef,
    target_type: &DataType,
) -> Result<ArrayRef> {
    let target_field = Field::new("", target_type.clone(), true);
    cast_field_recursively(src, None, &target_field, StructFieldMatchMode::Positional)
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct WriteContainerAlignUdf {
    signature: Signature,
    target: FieldRef,
    mode: StructFieldMatchMode,
    session_timezone: Option<Arc<str>>,
}

impl WriteContainerAlignUdf {
    pub fn new(
        target: FieldRef,
        mode: StructFieldMatchMode,
        session_timezone: Option<Arc<str>>,
    ) -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            target,
            mode,
            session_timezone,
        }
    }

    pub fn target(&self) -> &FieldRef {
        &self.target
    }

    pub fn mode(&self) -> StructFieldMatchMode {
        self.mode
    }

    pub fn session_timezone(&self) -> Option<&Arc<str>> {
        self.session_timezone.as_ref()
    }
}

impl ScalarUDFImpl for WriteContainerAlignUdf {
    fn name(&self) -> &str {
        "write_container_align"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(self.target.data_type().clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [source] = args.arg_fields else {
            return exec_err!("write_container_align expects one argument");
        };
        Ok(Arc::new(self.target.as_ref().clone().with_nullable(
            source.is_nullable() || self.target.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [source] = args.args.as_slice() else {
            return exec_err!("write_container_align expects one argument");
        };
        if args.number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(
                self.target.data_type(),
            )));
        }
        let source_field = args.arg_fields.first().map(AsRef::as_ref);
        let scalar = matches!(source, ColumnarValue::Scalar(_));
        let array = source.to_array(if scalar { 1 } else { args.number_rows })?;
        let output = cast_field_recursively_with_tz(
            &array,
            source_field,
            &self.target,
            self.mode,
            self.session_timezone.as_deref(),
        )?;
        if scalar {
            Ok(ColumnarValue::Scalar(
                crate::utils::scalar::scalar_from_array(&output, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

pub fn read_record_batches(data: &[u8]) -> Result<Vec<RecordBatch>> {
    let cursor = Cursor::new(data);
    let reader = StreamReader::try_new(cursor, None)?;
    let mut batches = Vec::new();
    for batch in reader {
        batches.push(batch?);
    }
    Ok(batches)
}

pub fn write_record_batches(batches: &[RecordBatch], schema: &Schema) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    let mut writer = StreamWriter::try_new(&mut output, schema)?;
    for batch in batches {
        writer.write(batch)?;
    }
    writer.finish()?;
    Ok(output)
}

pub fn record_batch_with_schema(batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    Ok(RecordBatch::try_new_with_options(
        schema.clone(),
        batch.columns().to_vec(),
        &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
    )?)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int32Array, StructArray};
    use datafusion::arrow::datatypes::{Field, Fields};

    use super::*;

    fn make_struct_array(fields: Vec<Field>, columns: Vec<ArrayRef>) -> StructArray {
        let field_refs_vec: Vec<FieldRef> = fields.into_iter().map(Arc::new).collect();
        let field_refs: Fields = field_refs_vec.into();
        StructArray::new(field_refs, columns, None)
    }

    #[test]
    fn cast_struct_reorders_fields_by_name() {
        let a_values = Arc::new(Int32Array::from(vec![Some(1), Some(2)]));
        let b_values = Arc::new(Int32Array::from(vec![Some(10), Some(20)]));
        let a_ref: ArrayRef = a_values.clone();
        let b_ref: ArrayRef = b_values.clone();
        let struct_array = Arc::new(make_struct_array(
            vec![
                Field::new("b", DataType::Int32, true),
                Field::new("a", DataType::Int32, true),
            ],
            vec![b_ref, a_ref],
        ));

        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("b", DataType::Int32, true)),
                    Arc::new(Field::new("a", DataType::Int32, true)),
                ]
                .into(),
            ),
            true,
        )]));

        let batch = RecordBatch::try_new(input_schema, vec![struct_array]).unwrap();

        let target_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("a", DataType::Int32, true)),
                    Arc::new(Field::new("b", DataType::Int32, true)),
                ]
                .into(),
            ),
            true,
        )]));

        let casted = cast_record_batch_relaxed_tz(&batch, &target_schema).unwrap();
        let payload = casted
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let a_cast = payload
            .column_by_name("a")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let b_cast = payload
            .column_by_name("b")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();

        assert_eq!(a_cast.values(), a_values.values());
        assert_eq!(b_cast.values(), b_values.values());
    }

    #[test]
    fn cast_struct_populates_missing_optional_fields() {
        let a_values = Arc::new(Int32Array::from(vec![Some(5), Some(6)]));
        let a_ref: ArrayRef = a_values.clone();
        let struct_array = Arc::new(make_struct_array(
            vec![Field::new("a", DataType::Int32, true)],
            vec![a_ref],
        ));
        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(vec![Arc::new(Field::new("a", DataType::Int32, true))].into()),
            true,
        )]));
        let batch = RecordBatch::try_new(input_schema, vec![struct_array]).unwrap();

        let target_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("a", DataType::Int32, true)),
                    Arc::new(Field::new("b", DataType::Int32, true)),
                ]
                .into(),
            ),
            true,
        )]));

        let casted = cast_record_batch_relaxed_tz(&batch, &target_schema).unwrap();
        let payload = casted
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let b_cast = payload
            .column_by_name("b")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(b_cast.null_count(), b_cast.len());
    }
}
