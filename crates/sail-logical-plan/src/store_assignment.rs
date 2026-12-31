// SPDX-License-Identifier: Apache-2.0

use datafusion::functions::expr_fn::{isnan, trunc};
use datafusion_common::arrow::datatypes::{DataType, IntervalUnit, TimeUnit};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::{Expr, bitwise_shift_left, bitwise_shift_right, cast, lit, try_cast, when};

// Iceberg BINARY and FIXED use different Arrow storage for the same Spark
// binary type. The cast to FixedSizeBinary still validates each value's width.
fn same_scalar_type(source: &DataType, target: &DataType) -> bool {
    source == target || (source.is_binary() && target.is_binary())
}

/// Spark ANSI assignment for scalar values. Callers handle NULL and nested fields.
pub fn ansi_store_assignment_compatible(write_type: &DataType, target_type: &DataType) -> bool {
    same_scalar_type(write_type, target_type)
        || (write_type.is_numeric() && target_type.is_numeric())
        || (is_atomic_type(write_type) && target_type.is_string())
        || (is_datetime_type(write_type) && is_datetime_type(target_type))
        || interval_family_matches(write_type, target_type)
}

/// Spark STRICT assignment for scalar values.
pub fn strict_store_assignment_compatible(write_type: &DataType, target_type: &DataType) -> bool {
    same_scalar_type(write_type, target_type)
        || decimal_wider_than(target_type, write_type)
        || decimal_tighter_than(write_type, target_type)
        || legal_numeric_precedence(write_type, target_type)
        || (is_date_type(write_type) && is_timestamp_type(target_type))
        || (is_timestamp_type(write_type) && is_timestamp_type(target_type))
        || (is_atomic_type(write_type) && target_type.is_string())
        || (is_timestamp_ltz_type(write_type) && matches!(target_type, DataType::Int64))
        || (matches!(write_type, DataType::Int64) && is_timestamp_ltz_type(target_type))
        || interval_family_matches(write_type, target_type)
}

fn is_datetime_type(data_type: &DataType) -> bool {
    is_date_type(data_type) || is_timestamp_type(data_type)
}

fn is_date_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Date32 | DataType::Date64)
}

fn is_timestamp_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Timestamp(_, _))
}

pub fn is_timestamp_ltz_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Timestamp(TimeUnit::Microsecond, Some(_))
    )
}

fn is_atomic_type(data_type: &DataType) -> bool {
    !matches!(data_type, DataType::Null) && !data_type.is_nested()
}

fn decimal_parts(data_type: &DataType) -> Option<(u8, i8)> {
    match data_type {
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => Some((*precision, *scale)),
        _ => None,
    }
}

fn integral_decimal_precision(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Int8 | DataType::UInt8 => Some(3),
        DataType::Int16 | DataType::UInt16 => Some(5),
        DataType::Int32 | DataType::UInt32 => Some(10),
        DataType::Int64 | DataType::UInt64 => Some(20),
        _ => None,
    }
}

fn decimal_wider_than(target_type: &DataType, write_type: &DataType) -> bool {
    let Some((target_precision, target_scale)) = decimal_parts(target_type) else {
        return false;
    };
    let write_decimal = decimal_parts(write_type)
        .or_else(|| integral_decimal_precision(write_type).map(|precision| (precision, 0)));
    let Some((write_precision, write_scale)) = write_decimal else {
        return false;
    };
    i16::from(target_precision) - i16::from(target_scale)
        >= i16::from(write_precision) - i16::from(write_scale)
        && target_scale >= write_scale
}

fn decimal_tighter_than(write_type: &DataType, target_type: &DataType) -> bool {
    let Some((write_precision, write_scale)) = decimal_parts(write_type) else {
        return false;
    };
    if let Some((target_precision, target_scale)) = decimal_parts(target_type) {
        return i16::from(write_precision) - i16::from(write_scale)
            <= i16::from(target_precision) - i16::from(target_scale)
            && write_scale <= target_scale;
    }
    integral_decimal_precision(target_type)
        .is_some_and(|target_precision| write_precision < target_precision && write_scale == 0)
}

fn legal_numeric_precedence(write_type: &DataType, target_type: &DataType) -> bool {
    let rank = |data_type: &DataType| match data_type {
        DataType::Int8 => Some(0),
        DataType::Int16 => Some(1),
        DataType::Int32 => Some(2),
        DataType::Int64 => Some(3),
        DataType::Float16 | DataType::Float32 => Some(4),
        DataType::Float64 => Some(5),
        _ => None,
    };
    if let (Some(write_rank), Some(target_rank)) = (rank(write_type), rank(target_type)) {
        return write_rank < target_rank;
    }

    let unsigned_bits = |data_type: &DataType| match data_type {
        DataType::UInt8 => Some(8),
        DataType::UInt16 => Some(16),
        DataType::UInt32 => Some(32),
        DataType::UInt64 => Some(64),
        _ => None,
    };
    let signed_bits = |data_type: &DataType| match data_type {
        DataType::Int8 => Some(8),
        DataType::Int16 => Some(16),
        DataType::Int32 => Some(32),
        DataType::Int64 => Some(64),
        _ => None,
    };
    match (unsigned_bits(write_type), unsigned_bits(target_type)) {
        (Some(write_bits), Some(target_bits)) => return write_bits < target_bits,
        (Some(write_bits), None) => {
            if let Some(target_bits) = signed_bits(target_type) {
                return write_bits < target_bits;
            }
            return matches!(
                target_type,
                DataType::Float16 | DataType::Float32 | DataType::Float64
            );
        }
        _ => {}
    }
    false
}

fn interval_family_matches(write_type: &DataType, target_type: &DataType) -> bool {
    matches!(
        (write_type, target_type),
        (
            DataType::Interval(IntervalUnit::YearMonth),
            DataType::Interval(IntervalUnit::YearMonth)
        ) | (
            DataType::Interval(IntervalUnit::DayTime | IntervalUnit::MonthDayNano),
            DataType::Interval(IntervalUnit::DayTime | IntervalUnit::MonthDayNano)
        )
    )
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/spark/blob/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/Cast.scala#L1138-L1334
// Spark narrows floating point values to INT or BIGINT with saturation,
// then uses the low bits for narrower signed types.
pub fn legacy_integer_cast(value: Expr, from: &DataType, to: &DataType) -> Result<Expr> {
    let integer = if from.is_floating() {
        let (min, max) = if *to == DataType::Int64 {
            (i64::MIN, i64::MAX)
        } else {
            (i64::from(i32::MIN), i64::from(i32::MAX))
        };
        let value = cast(value, DataType::Float64);
        when(isnan(value.clone()), lit(0_i64))
            .when(value.clone().gt_eq(lit(max as f64)), lit(max))
            .when(value.clone().lt_eq(lit(min as f64)), lit(min))
            .otherwise(try_cast(value, DataType::Int64))?
    } else if matches!(from, DataType::Decimal128(p, s) if i16::from(*p) - i16::from(*s) >= 19) {
        // BigDecimal.longValue truncates towards zero and keeps the low 64 bits.
        let modulus = lit(ScalarValue::Decimal128(Some(1_i128 << 64), 20, 0));
        let whole = cast(trunc(vec![value]), DataType::Decimal128(38, 0));
        let rem = whole % modulus.clone();
        let signed = when(rem.clone().gt(lit(i64::MAX)), rem.clone() - modulus.clone())
            .when(rem.clone().lt(lit(i64::MIN)), rem.clone() + modulus)
            .otherwise(rem)?;
        cast(signed, DataType::Int64)
    } else {
        cast(value, DataType::Int64)
    };
    let shift = match to {
        DataType::Int8 => 56_i64,
        DataType::Int16 => 48,
        DataType::Int32 => 32,
        _ => return Ok(integer),
    };
    let signed = bitwise_shift_right(bitwise_shift_left(integer, lit(shift)), lit(shift));
    Ok(cast(signed, to.clone()))
}
// SPDX-SnippetEnd
