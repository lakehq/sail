// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryBuilder, BooleanArray, Int64Builder, new_null_array,
};
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, exec_err, internal_err};
use datafusion_expr::{ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_expr_common::columnar_value::ColumnarValue;
use datafusion_expr_common::signature::{Signature, TypeSignature, Volatility};
use datafusion_functions::utils::make_scalar_function;

use crate::utils::hll_sketch::{estimate_hll_sketch, union_hll_sketch_bytes};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct HllSketchEstimate {
    signature: Signature,
}

impl Default for HllSketchEstimate {
    fn default() -> Self {
        Self::new()
    }
}

impl HllSketchEstimate {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Exact(vec![DataType::Binary]),
                    TypeSignature::Exact(vec![DataType::Null]),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for HllSketchEstimate {
    fn name(&self) -> &str {
        "hll_sketch_estimate"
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
        let [arg] = args.arg_fields else {
            return exec_err!(
                "hll_sketch_estimate requires 1 argument, got {}",
                args.arg_fields.len()
            );
        };
        match arg.data_type() {
            DataType::Binary | DataType::Null => Ok(Arc::new(Field::new(
                self.name(),
                DataType::Int64,
                arg.is_nullable() || arg.data_type().is_null(),
            ))),
            data_type => {
                exec_err!("hll_sketch_estimate requires a binary argument, got {data_type}")
            }
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { args, .. } = args;
        if args.len() != 1 {
            return exec_err!(
                "hll_sketch_estimate requires 1 argument, got {}",
                args.len()
            );
        }
        make_scalar_function(hll_sketch_estimate_inner, vec![])(&args)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct HllUnion {
    signature: Signature,
}

impl Default for HllUnion {
    fn default() -> Self {
        Self::new()
    }
}

impl HllUnion {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(2), TypeSignature::Any(3)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for HllUnion {
    fn name(&self) -> &str {
        "hll_union"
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
        validate_hll_union_fields("hll_union", args.arg_fields)?;
        let nullable = args
            .arg_fields
            .iter()
            .any(|f| f.is_nullable() || f.data_type().is_null());
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Binary,
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { mut args, .. } = args;
        if args.len() == 2 {
            args.push(ColumnarValue::Scalar(
                datafusion_common::ScalarValue::Boolean(Some(false)),
            ));
        }
        if args.len() != 3 {
            return exec_err!("hll_union requires 2 or 3 arguments, got {}", args.len());
        }
        make_scalar_function(hll_union_inner, vec![])(&args)
    }
}

fn hll_sketch_estimate_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    if matches!(args[0].data_type(), DataType::Null) {
        return Ok(new_null_array(&DataType::Int64, args[0].len()));
    }
    let sketches = as_binary_array(&args[0], "hll_sketch_estimate")?;
    let mut builder = Int64Builder::with_capacity(sketches.len());
    for row in 0..sketches.len() {
        if sketches.is_null(row) {
            builder.append_null();
        } else {
            builder.append_value(estimate_hll_sketch(
                sketches.value(row),
                "hll_sketch_estimate",
            )?);
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn hll_union_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    if args
        .iter()
        .any(|arg| matches!(arg.data_type(), DataType::Null))
    {
        return Ok(new_null_array(&DataType::Binary, args[0].len()));
    }
    let left = as_binary_array(&args[0], "hll_union")?;
    let right = as_binary_array(&args[1], "hll_union")?;
    let allow_different_lg_config_k = as_bool_array(&args[2], "hll_union")?;
    let mut builder = BinaryBuilder::new();
    for row in 0..left.len() {
        if left.is_null(row) || right.is_null(row) || allow_different_lg_config_k.is_null(row) {
            builder.append_null();
        } else {
            let value = union_hll_sketch_bytes(
                left.value(row),
                right.value(row),
                allow_different_lg_config_k.value(row),
                "hll_union",
            )?;
            builder.append_value(value);
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn validate_hll_union_fields(function_name: &str, arg_fields: &[FieldRef]) -> Result<()> {
    let (left, right, allow_different_lg_config_k) = match arg_fields {
        [left, right] => (left, right, None),
        [left, right, allow] => (left, right, Some(allow)),
        _ => {
            return exec_err!(
                "{function_name} received invalid argument count: {}",
                arg_fields.len()
            );
        }
    };
    for field in [left, right] {
        if !matches!(field.data_type(), DataType::Binary | DataType::Null) {
            return exec_err!(
                "{function_name} requires binary sketch arguments, got {}",
                field.data_type()
            );
        }
    }
    if let Some(allow) = allow_different_lg_config_k
        && !matches!(allow.data_type(), DataType::Boolean | DataType::Null)
    {
        return exec_err!(
            "{function_name} requires a boolean allowDifferentLgConfigK argument, got {}",
            allow.data_type()
        );
    }
    Ok(())
}

fn as_binary_array<'a>(array: &'a ArrayRef, function_name: &str) -> Result<&'a BinaryArray> {
    array.as_any().downcast_ref::<BinaryArray>().ok_or_else(|| {
        datafusion_common::DataFusionError::Internal(format!(
            "{function_name} expected BinaryArray, got {}",
            array.data_type()
        ))
    })
}

fn as_bool_array<'a>(array: &'a ArrayRef, function_name: &str) -> Result<&'a BooleanArray> {
    array
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| {
            datafusion_common::DataFusionError::Internal(format!(
                "{function_name} expected BooleanArray, got {}",
                array.data_type()
            ))
        })
}
