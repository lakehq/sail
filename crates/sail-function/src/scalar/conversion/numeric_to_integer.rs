// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, GenericListArray, OffsetSizeTrait};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Field, FieldRef, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type,
};
use datafusion_common::{Result, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_functions::utils::make_scalar_function;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};

/// Spark non-ANSI cast of numbers, or arrays of numbers, to an integer type. Overflow never fails.
///
/// - Integers and decimals: drop fraction, keep low bits.
/// - FLOAT and DOUBLE: clamp to BIGINT for a BIGINT target, else to INT. Narrower targets keep
///   low bits of that INT. NaN becomes 0.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct NumericToInteger {
    signature: Signature,
    target_type: DataType,
}

impl NumericToInteger {
    pub fn new(target_type: DataType) -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            target_type,
        }
    }

    pub fn target_type(&self) -> &DataType {
        &self.target_type
    }

    /// True if cast is supported and source type can hold out-of-range values.
    /// Other supported types: ordinary cast gives same result.
    pub fn is_overflow_possible(from: &DataType, to: &DataType) -> bool {
        let (bytes, digits) = match (from, to) {
            (from, DataType::List(to) | DataType::LargeList(to)) => {
                return list_item(from).is_some_and(|from| {
                    Self::is_overflow_possible(from.data_type(), to.data_type())
                });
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
}

impl ScalarUDFImpl for NumericToInteger {
    fn name(&self) -> &str {
        "spark_numeric_to_integer"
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
        // Spark `Cast.forceNullable`: FLOAT, DOUBLE and DECIMAL to integer is always nullable.
        let nullable = args.arg_fields.iter().any(|field| {
            field.is_nullable() || field.data_type().is_floating() || field.data_type().is_decimal()
        });
        Ok(Arc::new(Field::new(
            self.name(),
            self.target_type.clone(),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        make_scalar_function(
            |args| {
                let [array] = args else {
                    return Err(invalid_arg_count_exec_err(self.name(), (1, 1), args.len()));
                };
                cast_array(array, &self.target_type)
            },
            vec![],
        )(&args.args)
    }
}

fn cast_array(array: &ArrayRef, target_type: &DataType) -> Result<ArrayRef> {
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
            let factor = 10_i128.pow(u32::from(scale.unsigned_abs()));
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
                "spark_numeric_to_integer",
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
            "spark_numeric_to_integer",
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
