// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, GenericListArray, OffsetSizeTrait};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, FieldRef, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
};
use datafusion_common::{Result, internal_err};

use crate::error::unsupported_data_type_exec_err;

/// True if cast is supported and source type can hold out-of-range values.
/// Other supported types: ordinary cast gives same result.
pub(super) fn is_overflow_possible(from: &DataType, to: &DataType) -> bool {
    let (bytes, digits) = match (from, to) {
        (from, DataType::List(to) | DataType::LargeList(to)) => {
            return list_item(from)
                .is_some_and(|from| is_overflow_possible(from.data_type(), to.data_type()));
        }
        (_, DataType::Int8) => (1, 3),
        (_, DataType::Int16) => (2, 5),
        (_, DataType::Int32) => (4, 10),
        (_, DataType::Int64) => (8, 19),
        _ => return false,
    };
    match from {
        DataType::Float32 | DataType::Float64 => true,
        DataType::Decimal128(precision, scale) => {
            i16::from(*precision) - i16::from(*scale) >= digits
        }
        from if from.is_signed_integer() => {
            from.primitive_width().is_some_and(|width| width > bytes)
        }
        _ => false,
    }
}

/// Spark non-ANSI cast of numbers, or arrays of numbers, to an integer type. Overflow never fails.
///
/// - Integers and decimals: drop fraction, keep low bits.
/// - FLOAT and DOUBLE: clamp to BIGINT for a BIGINT target, else to INT. Narrower targets keep
///   low bits of that INT. NaN becomes 0.
pub(super) fn cast_array(array: &ArrayRef, target_type: &DataType) -> Result<ArrayRef> {
    match target_type {
        DataType::List(item) => return cast_list::<i32>(array, item),
        DataType::LargeList(item) => return cast_list::<i64>(array, item),
        _ => {}
    }
    #[expect(clippy::cast_possible_truncation)]
    let values = match array.data_type() {
        DataType::Float32 | DataType::Float64 => {
            let values = cast(array, &DataType::Float64)?;
            let values = values.as_primitive::<Float64Type>();
            if target_type == &DataType::Int64 {
                values.unary::<_, Int64Type>(|value| value as i64)
            } else {
                values.unary::<_, Int64Type>(|value| i64::from(value as i32))
            }
        }
        DataType::Decimal128(_, scale) => {
            // Wraps only for scale below -38. Low bits stay exact.
            let factor = 10_i128.wrapping_pow(u32::from(scale.unsigned_abs()));
            let values = array.as_primitive::<Decimal128Type>();
            if *scale < 0 {
                values.unary::<_, Int64Type>(|value| value.wrapping_mul(factor) as i64)
            } else {
                values.unary::<_, Int64Type>(|value| (value / factor) as i64)
            }
        }
        from if from.is_signed_integer() => cast(array, &DataType::Int64)?
            .as_primitive::<Int64Type>()
            .clone(),
        other => {
            return Err(unsupported_data_type_exec_err(
                "spark_cast",
                "numeric",
                other,
            ));
        }
    };
    #[expect(clippy::cast_possible_truncation)]
    let result: ArrayRef = match target_type {
        DataType::Int8 => Arc::new(values.unary::<_, Int8Type>(|value| value as i8)),
        DataType::Int16 => Arc::new(values.unary::<_, Int16Type>(|value| value as i16)),
        DataType::Int32 => Arc::new(values.unary::<_, Int32Type>(|value| value as i32)),
        DataType::Int64 => Arc::new(values),
        other => return internal_err!("invalid integer type: {other}"),
    };
    Ok(result)
}

/// Item field of any Arrow list encoding.
fn list_item(data_type: &DataType) -> Option<&FieldRef> {
    match data_type {
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::FixedSizeList(item, _)
        | DataType::ListView(item)
        | DataType::LargeListView(item) => Some(item),
        _ => None,
    }
}

fn cast_list<O: OffsetSizeTrait>(array: &ArrayRef, item: &FieldRef) -> Result<ArrayRef> {
    let Some(source_item) = list_item(array.data_type()) else {
        return Err(unsupported_data_type_exec_err(
            "spark_cast",
            "ARRAY",
            array.data_type(),
        ));
    };
    // Source encoding can differ from target, e.g. LargeList from an Arrow file.
    // Change encoding only: ordinary cast rejects out-of-range items.
    let encoding = GenericListArray::<O>::DATA_TYPE_CONSTRUCTOR(Arc::clone(source_item));
    let array = cast(array, &encoding)?;
    let list = array.as_list::<O>();
    Ok(Arc::new(GenericListArray::<O>::try_new(
        Arc::clone(item),
        list.offsets().clone(),
        cast_array(list.values(), item.data_type())?,
        list.nulls().cloned(),
    )?))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Decimal128Array, Int64Array};

    use super::*;

    #[test]
    fn test_large_negative_scale_keeps_low_bits() -> Result<()> {
        // 10^39 does not fit in `i128`.
        let array = Decimal128Array::from(vec![1, -7]).with_precision_and_scale(1, -39)?;
        let result = cast_array(&(Arc::new(array) as ArrayRef), &DataType::Int64)?;
        let factor = (0..39).fold(1_i64, |value, _| value.wrapping_mul(10));
        assert_eq!(
            result.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![factor, factor.wrapping_mul(-7)])
        );
        Ok(())
    }
}
