// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryBuilder, BinaryViewArray, BooleanArray, Int64Builder,
    new_null_array,
};
use arrow::datatypes::DataType;
use datafusion_common::{Result, exec_err};
use datafusion_expr::{ScalarFunctionArgs, ScalarUDFImpl};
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
                    TypeSignature::Exact(vec![DataType::BinaryView]),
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

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if arg_types.len() != 1 {
            return exec_err!(
                "hll_sketch_estimate requires 1 argument, got {}",
                arg_types.len()
            );
        }
        match arg_types[0] {
            DataType::Binary | DataType::BinaryView | DataType::Null => Ok(DataType::Int64),
            ref data_type => {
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

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        validate_hll_union_types("hll_union", arg_types)?;
        Ok(DataType::Binary)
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

fn validate_hll_union_types(function_name: &str, arg_types: &[DataType]) -> Result<()> {
    if !(2..=3).contains(&arg_types.len()) {
        return exec_err!(
            "{function_name} received invalid argument count: {}",
            arg_types.len()
        );
    }
    for data_type in &arg_types[0..2] {
        if !matches!(
            data_type,
            DataType::Binary | DataType::BinaryView | DataType::Null
        ) {
            return exec_err!("{function_name} requires binary sketch arguments, got {data_type}");
        }
    }
    if arg_types.len() == 3 && !matches!(arg_types[2], DataType::Boolean | DataType::Null) {
        return exec_err!(
            "{function_name} requires a boolean allowDifferentLgConfigK argument, got {}",
            arg_types[2]
        );
    }
    Ok(())
}

enum BinarySliceArray<'a> {
    Binary(&'a BinaryArray),
    View(&'a BinaryViewArray),
}

impl<'a> BinarySliceArray<'a> {
    fn len(&self) -> usize {
        match self {
            Self::Binary(a) => a.len(),
            Self::View(a) => a.len(),
        }
    }

    fn is_null(&self, row: usize) -> bool {
        match self {
            Self::Binary(a) => a.is_null(row),
            Self::View(a) => a.is_null(row),
        }
    }

    fn value(&self, row: usize) -> &'a [u8] {
        match self {
            Self::Binary(a) => a.value(row),
            Self::View(a) => a.value(row),
        }
    }
}

fn as_binary_array<'a>(array: &'a ArrayRef, function_name: &str) -> Result<BinarySliceArray<'a>> {
    if let Some(a) = array.as_any().downcast_ref::<BinaryArray>() {
        return Ok(BinarySliceArray::Binary(a));
    }
    if let Some(a) = array.as_any().downcast_ref::<BinaryViewArray>() {
        return Ok(BinarySliceArray::View(a));
    }
    Err(datafusion_common::DataFusionError::Internal(format!(
        "{function_name} expected BinaryArray or BinaryViewArray, got {}",
        array.data_type()
    )))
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
