// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::sync::Arc;

use datafusion::arrow::array::{Array, as_primitive_array};
use datafusion::arrow::compute::binary;
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Field, FieldRef, Float32Type, Float64Type, Int32Type, Int64Type,
};
use datafusion_common::{Result, ScalarValue, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use crate::error::{
    generic_exec_err, invalid_arg_count_exec_err, unsupported_data_type_exec_err,
    unsupported_data_types_exec_err,
};
use crate::scalar::math::utils::decimal::round_decimal_base;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct BRound {
    signature: Signature,
}

impl Default for BRound {
    fn default() -> Self {
        Self::new()
    }
}

impl BRound {
    pub fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for BRound {
    fn name(&self) -> &str {
        "spark_bround"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `RoundBase.nullable = true`, unconditional; `BRound` inherits it and declares no
    /// `nullable` of its own.
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/mathExpressions.scala#L1563>
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let arg_types = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect::<Vec<_>>();
        if !(1..=2).contains(&arg_types.len()) {
            return Err(invalid_arg_count_exec_err(
                "spark_bround",
                (1, 2),
                arg_types.len(),
            ));
        }
        let t = &arg_types[0];
        let data_type = match t {
            DataType::Decimal128(precision, scale) => {
                let target_scale = match args.scalar_arguments.get(1) {
                    None => 0,
                    Some(Some(ScalarValue::Int32(value))) => value.unwrap_or(0),
                    Some(_) => {
                        return Err(generic_exec_err(
                            "spark_bround",
                            "Target scale must be Integer literal",
                        ));
                    }
                };
                let (precision, scale) =
                    round_decimal_base(*precision as i32, *scale as i32, target_scale, true);
                DataType::Decimal128(precision, scale)
            }
            DataType::Float64 | DataType::Float32 | DataType::Decimal256(_, _) => DataType::Float64,
            DataType::Int32 => DataType::Int32,
            DataType::Int64 => DataType::Int64,
            _ => {
                return Err(unsupported_data_type_exec_err(
                    "spark_bround",
                    "Float64, Float32, Decimal128, Decimal256, Int32, Int64",
                    t,
                ));
            }
        };
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, return_field, ..
        } = args;
        let args: Vec<ColumnarValue> = match args.len() {
            1 => vec![
                args[0].clone(),
                ColumnarValue::Scalar(ScalarValue::Int32(Some(0))),
            ],
            2 => args.to_vec(),
            _ => {
                return Err(invalid_arg_count_exec_err(
                    "spark_bround",
                    (1, 2),
                    args.len(),
                ));
            }
        };
        let [x, d] = args.as_slice() else {
            return Err(invalid_arg_count_exec_err(
                "spark_bround",
                (2, 2),
                args.len(),
            ));
        };
        let len = match (x, d) {
            (ColumnarValue::Array(arr), _) => arr.len(),
            (_, ColumnarValue::Array(arr)) => arr.len(),
            (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_)) => 1,
        };

        let x_array = match x {
            ColumnarValue::Array(arr) => arr.clone(),
            ColumnarValue::Scalar(scalar) => scalar.to_array_of_size(len)?,
        };

        let d_array = match d {
            ColumnarValue::Array(arr) => arr.clone(),
            ColumnarValue::Scalar(scalar) => scalar.to_array_of_size(len)?,
        };

        match (x_array.data_type(), d_array.data_type()) {
            (DataType::Float64, DataType::Int32) => {
                let x = as_primitive_array::<Float64Type>(&x_array);
                let d = as_primitive_array::<Int32Type>(&d_array);
                let result = binary::<Float64Type, Int32Type, _, Float64Type>(x, d, |x, s| {
                    spark_bround_f64(x, s)
                })?;
                Ok(ColumnarValue::Array(Arc::new(result)))
            }

            (DataType::Float32, DataType::Int32) => {
                let x = as_primitive_array::<Float32Type>(&x_array);
                let d = as_primitive_array::<Int32Type>(&d_array);
                let result = binary::<Float32Type, Int32Type, _, Float32Type>(x, d, |x, s| {
                    let pow = 10f32.powi(s);
                    round_half_to_even_f32(x * pow) / pow
                })?;
                Ok(ColumnarValue::Array(Arc::new(result)))
            }

            (DataType::Int32, DataType::Int32) => {
                let x = as_primitive_array::<Int32Type>(&x_array);
                let d = as_primitive_array::<Int32Type>(&d_array);
                let result = binary::<Int32Type, Int32Type, _, Int32Type>(x, d, |x, s| {
                    let pow = 10f64.powi(s);
                    (round_half_to_even_f64(x as f64 * pow) / pow) as i32
                })?;
                Ok(ColumnarValue::Array(Arc::new(result)))
            }

            (DataType::Int64, DataType::Int32) => {
                let x = as_primitive_array::<Int64Type>(&x_array);
                let d = as_primitive_array::<Int32Type>(&d_array);
                let result = binary::<Int64Type, Int32Type, _, Int64Type>(x, d, |x, s| {
                    let pow = 10f64.powi(s);
                    (round_half_to_even_f64(x as f64 * pow).round() / pow).round() as i64
                })?;
                Ok(ColumnarValue::Array(Arc::new(result)))
            }

            (DataType::Decimal128(_, scale), DataType::Int32) => {
                let scale = *scale;
                let x = as_primitive_array::<Decimal128Type>(&x_array);
                let d = as_primitive_array::<Int32Type>(&d_array);
                let result =
                    binary::<Decimal128Type, Int32Type, _, Decimal128Type>(x, d, |x, s| {
                        spark_bround_decimal(x, scale, s)
                    })?
                    .with_data_type(return_field.data_type().clone());
                Ok(ColumnarValue::Array(Arc::new(result)))
            }

            (dt_x, dt_d) => Err(unsupported_data_types_exec_err(
                "spark_bround",
                "Float32 | Float64 | Int32 | Int64 with Int32/Float64",
                &[dt_x.clone(), dt_d.clone()],
            )),
        }
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        // FIXME check if need delete coerce
        match types.len() {
            1 => {
                let x_type: &DataType = &types[0];
                let valid_x: bool = matches!(
                    x_type,
                    DataType::Float32
                        | DataType::Float64
                        | DataType::Decimal128(_, _)
                        | DataType::Decimal256(_, _)
                        | DataType::Int32
                        | DataType::Int64
                );

                if valid_x {
                    Ok(vec![x_type.clone(), DataType::Int32])
                } else {
                    Err(unsupported_data_types_exec_err(
                        "spark_bround",
                        "Float32 | Float64 | Decimal128 | Decimal256 | Int32 | Int64",
                        types,
                    ))
                }
            }
            2 => {
                let x_type: &DataType = &types[0];
                let scale_type: &DataType = &types[1];

                let valid_x: bool = matches!(
                    x_type,
                    DataType::Float32
                        | DataType::Float64
                        | DataType::Decimal128(_, _)
                        | DataType::Decimal256(_, _)
                        | DataType::Int32
                        | DataType::Int64
                );
                let valid_scale: bool = matches!(scale_type, DataType::Int32);

                if valid_x && valid_scale {
                    Ok(vec![x_type.clone(), scale_type.clone()])
                } else {
                    Err(unsupported_data_types_exec_err(
                        "spark_bround",
                        "Float32 | Float64 | Decimal128 | Decimal256 | Int32 | Int64, Int32",
                        types,
                    ))
                }
            }
            _ => Err(invalid_arg_count_exec_err(
                "spark_bround",
                (1, 2),
                types.len(),
            )),
        }
    }
}

fn round_half_to_even_f64(value: f64) -> f64 {
    let rounded: f64 = value.trunc();
    let fraction: f64 = value - rounded;

    if fraction.abs() != 0.5 {
        return value.round();
    }

    if (rounded as i64) % 2 == 0 {
        rounded
    } else if value > 0.0 {
        rounded + 1.0
    } else {
        rounded - 1.0
    }
}

fn round_half_to_even_f32(value: f32) -> f32 {
    let rounded: f32 = value.trunc();
    let fraction: f32 = value - rounded;

    if fraction.abs() != 0.5 {
        return value.round();
    }

    if (rounded as i32) % 2 == 0 {
        rounded
    } else if value > 0.0 {
        rounded + 1.0
    } else {
        rounded - 1.0
    }
}

fn spark_bround_f64(x: f64, scale: i32) -> f64 {
    let factor: f64 = 10f64.powi(scale);
    let shifted: f64 = x * factor;

    let rounded = if (shifted - shifted.round()).abs() == 0.5 {
        round_half_to_even_f64(shifted)
    } else {
        shifted.round()
    };

    rounded / factor
}

fn spark_bround_decimal(value: i128, scale: i8, target_scale: i32) -> i128 {
    let digits = scale as i32 - target_scale;
    if digits <= 0 {
        return value;
    }
    let Some(divisor) = 10_i128.checked_pow(digits as u32) else {
        return 0;
    };
    let quotient = value / divisor;
    let remainder = (value % divisor).abs();
    let rounded = match remainder.cmp(&(divisor - remainder)) {
        Ordering::Greater => quotient + value.signum(),
        Ordering::Equal if quotient % 2 != 0 => quotient + value.signum(),
        _ => quotient,
    };
    if target_scale < 0 {
        rounded * 10_i128.pow(-target_scale as u32)
    } else {
        rounded
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{AsArray, Float64Array, Int32Array};
    use datafusion::arrow::datatypes::Field;
    use datafusion_common::config::ConfigOptions;

    use super::*;

    #[test]
    fn test_bround_null_propagation() -> Result<()> {
        // NULL in `x` on some rows, NULL in `d` (scale) on others.
        let x = Float64Array::from(vec![Some(2.5), None, Some(3.5), Some(1.25)]);
        let d = Int32Array::from(vec![Some(0), Some(0), None, Some(1)]);
        let x_field = Arc::new(Field::new("x", DataType::Float64, true));
        let d_field = Arc::new(Field::new("d", DataType::Int32, true));

        let result = BRound::new().invoke_with_args(ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(Arc::new(x)),
                ColumnarValue::Array(Arc::new(d)),
            ],
            arg_fields: vec![x_field, d_field.clone()],
            number_rows: 4,
            return_field: Arc::new(Field::new("result", DataType::Float64, true)),
            config_options: Arc::new(ConfigOptions::default()),
        })?;

        let output = result.into_array(4)?;
        let output = output.as_primitive::<Float64Type>();

        // Row 0: valid tie-to-even -> 2.0
        assert!(output.is_valid(0));
        assert_eq!(output.value(0), 2.0);
        // Row 1: NULL x -> NULL
        assert!(output.is_null(1));
        // Row 2: NULL scale -> NULL
        assert!(output.is_null(2));
        // Row 3: valid -> 1.2
        assert!(output.is_valid(3));
        assert_eq!(output.value(3), 1.2);
        Ok(())
    }

    #[test]
    fn test_bround_f64_positive_scale() {
        assert_eq!(spark_bround_f64(1.25, 1), 1.2);
        assert_eq!(spark_bround_f64(1.35, 1), 1.4);
    }
    #[test]
    fn test_bround_f64_zero_scale() {
        assert_eq!(spark_bround_f64(2.5, 0), 2.0);
        assert_eq!(spark_bround_f64(3.5, 0), 4.0);
        assert_eq!(spark_bround_f64(-2.5, 0), -2.0);
        assert_eq!(spark_bround_f64(-3.5, 0), -4.0);
    }
    #[test]
    fn test_bround_f64_negative_scale() {
        assert_eq!(spark_bround_f64(25.0, -1), 20.0);
        assert_eq!(spark_bround_f64(35.0, -1), 40.0);
        assert_eq!(spark_bround_f64(-25.0, -1), -20.0);
        assert_eq!(spark_bround_f64(-35.0, -1), -40.0);
    }
    #[test]
    fn test_bround_decimal() {
        assert_eq!(spark_bround_decimal(25, 1, 0), 2);
        assert_eq!(spark_bround_decimal(35, 1, 0), 4);
        assert_eq!(spark_bround_decimal(-25, 1, 0), -2);
        assert_eq!(spark_bround_decimal(-35, 1, 0), -4);
        assert_eq!(spark_bround_decimal(225, 2, 1), 22);
        assert_eq!(spark_bround_decimal(125, 3, 2), 12);
        assert_eq!(spark_bround_decimal(126, 3, 2), 13);
        assert_eq!(spark_bround_decimal(-5, 1, 0), 0);
        assert_eq!(spark_bround_decimal(-6, 1, 0), -1);
        assert_eq!(spark_bround_decimal(25, 1, 3), 25);
        assert_eq!(spark_bround_decimal(25, 0, -1), 20);
        assert_eq!(spark_bround_decimal(35, 0, -1), 40);
        assert_eq!(spark_bround_decimal(250, 1, -1), 20);
        assert_eq!(spark_bround_decimal(i128::MAX / 10, 0, -40), 0);
    }
    #[test]
    fn test_bround_no_tie() {
        assert_eq!(spark_bround_f64(2.4, 0), 2.0);
        assert_eq!(spark_bround_f64(2.6, 0), 3.0);
        assert_eq!(spark_bround_f64(-2.4, 0), -2.0);
        assert_eq!(spark_bround_f64(-2.6, 0), -3.0);
    }
}
