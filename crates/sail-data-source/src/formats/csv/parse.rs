// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanArray, Date32Array, DurationMicrosecondArray, Int8Array, Int16Array,
    Int32Array, Int64Array, IntervalYearMonthArray, PrimitiveArray, StringArray,
    TimestampMicrosecondArray,
};
use arrow::compute::kernels::cast_utils::parse_decimal;
use arrow::datatypes::{
    DataType, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, DecimalType, Field,
    IntervalUnit, TimeUnit,
};
use arrow::error::ArrowError;
use datafusion_common::ScalarValue;
use sail_common::spec;
use sail_function::scalar::csv::from_csv::parse_csv_interval;
use sail_function::scalar::json::from_json::FromJsonOptions;

/// Convert each token independently. Failed conversions become null for now so
/// the decoder can apply Spark's parse mode across the entire record.
pub(super) fn parse_column(
    values: &StringArray,
    field: &Field,
    temporal: Option<&FromJsonOptions>,
) -> Result<ArrayRef, ArrowError> {
    macro_rules! integers {
        ($array:ty) => {
            Arc::new(<$array>::from_iter(values.iter().map(|v| v?.parse().ok())))
        };
    }
    let data_type = field.data_type();
    let column: ArrayRef = match data_type {
        DataType::Int8 => integers!(Int8Array),
        DataType::Int16 => integers!(Int16Array),
        DataType::Int32 => integers!(Int32Array),
        DataType::Int64 => integers!(Int64Array),
        DataType::Boolean => Arc::new(BooleanArray::from_iter(values.iter().map(|v| {
            let v = v?;
            if v.eq_ignore_ascii_case("true") {
                Some(true)
            } else if v.eq_ignore_ascii_case("false") {
                Some(false)
            } else {
                None
            }
        }))),
        DataType::Date32 => Arc::new(Date32Array::from_iter(
            values.iter().map(|v| temporal?.date(v?)),
        )),
        DataType::Timestamp(unit, zone) => {
            let timestamps = TimestampMicrosecondArray::from_iter(
                values
                    .iter()
                    .map(|v| temporal?.timestamp_micros(v?, zone.is_none())),
            )
            .with_timezone_opt(zone.clone());
            if *unit != TimeUnit::Microsecond {
                return arrow::compute::cast(&timestamps, data_type);
            }
            Arc::new(timestamps)
        }
        DataType::Duration(TimeUnit::Microsecond) | DataType::Interval(IntervalUnit::YearMonth) => {
            let qualifier = field
                .metadata()
                .get(spec::SAIL_SPARK_INTERVAL_METADATA_KEY)
                .map(|metadata| spec::SparkIntervalMetadata::from_json(metadata))
                .transpose()
                .map_err(|e| ArrowError::CsvError(e.to_string()))?;
            let intervals = values
                .iter()
                .map(|v| parse_csv_interval(v?, data_type, qualifier, true).ok());
            if matches!(data_type, DataType::Duration(_)) {
                Arc::new(DurationMicrosecondArray::from_iter(intervals.map(
                    |v| match v? {
                        ScalarValue::DurationMicrosecond(value) => value,
                        _ => None,
                    },
                )))
            } else {
                Arc::new(IntervalYearMonthArray::from_iter(intervals.map(
                    |v| match v? {
                        ScalarValue::IntervalYearMonth(value) => value,
                        _ => None,
                    },
                )))
            }
        }
        DataType::Decimal32(p, s) => decimal_column::<Decimal32Type>(values, *p, *s)?,
        DataType::Decimal64(p, s) => decimal_column::<Decimal64Type>(values, *p, *s)?,
        DataType::Decimal128(p, s) => decimal_column::<Decimal128Type>(values, *p, *s)?,
        DataType::Decimal256(p, s) => decimal_column::<Decimal256Type>(values, *p, *s)?,
        // Binary is the UTF-8 bytes of the CSV token, including for "[AB CD]".
        _ => arrow::compute::cast(values, data_type)?,
    };
    Ok(column)
}

fn decimal_column<T: DecimalType>(
    values: &StringArray,
    precision: u8,
    scale: i8,
) -> Result<ArrayRef, ArrowError> {
    // Spark's ExprUtils.getDecimalParser removes commas for the default
    // locale but rejects surrounding spaces. Arrow would trim those spaces.
    let values = values.iter().map(|value| {
        let value = value?;
        let cleaned;
        let value = if value.contains(',') {
            cleaned = value.replace(',', "");
            &cleaned
        } else {
            value
        };
        if value.trim_ascii() != value {
            return None;
        }
        parse_decimal::<T>(value, precision, scale).ok()
    });
    Ok(Arc::new(
        PrimitiveArray::<T>::from_iter(values).with_precision_and_scale(precision, scale)?,
    ))
}
