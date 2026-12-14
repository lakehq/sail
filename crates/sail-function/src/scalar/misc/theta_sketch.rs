// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryBuilder, Int32Array, Int64Builder, new_null_array,
};
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, exec_err, internal_err};
use datafusion_expr::{ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_expr_common::columnar_value::ColumnarValue;
use datafusion_expr_common::signature::{Signature, TypeSignature, Volatility};
use datafusion_functions::utils::make_scalar_function;

use crate::utils::theta_sketch::{
    DEFAULT_LG_NOM_ENTRIES, difference_sketch_bytes, estimate_sketch, intersect_sketch_bytes,
    union_sketch_bytes, validate_lg_nom_entries,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ThetaSketchEstimate {
    signature: Signature,
}

impl Default for ThetaSketchEstimate {
    fn default() -> Self {
        Self::new()
    }
}

impl ThetaSketchEstimate {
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

impl ScalarUDFImpl for ThetaSketchEstimate {
    fn name(&self) -> &str {
        "theta_sketch_estimate"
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
                "theta_sketch_estimate requires 1 argument, got {}",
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
                exec_err!("theta_sketch_estimate requires a binary argument, got {data_type}")
            }
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { args, .. } = args;
        if args.len() != 1 {
            return exec_err!(
                "theta_sketch_estimate requires 1 argument, got {}",
                args.len()
            );
        }
        make_scalar_function(theta_sketch_estimate_inner, vec![])(&args)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ThetaUnion {
    signature: Signature,
}

impl Default for ThetaUnion {
    fn default() -> Self {
        Self::new()
    }
}

impl ThetaUnion {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(2), TypeSignature::Any(3)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for ThetaUnion {
    fn name(&self) -> &str {
        "theta_union"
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
        validate_binary_set_op_fields("theta_union", args.arg_fields, true)?;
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
                datafusion_common::ScalarValue::Int32(Some(DEFAULT_LG_NOM_ENTRIES)),
            ));
        }
        if args.len() != 3 {
            return exec_err!("theta_union requires 2 or 3 arguments, got {}", args.len());
        }
        make_scalar_function(theta_union_inner, vec![])(&args)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ThetaIntersection {
    signature: Signature,
}

impl Default for ThetaIntersection {
    fn default() -> Self {
        Self::new()
    }
}

impl ThetaIntersection {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Exact(vec![DataType::Binary, DataType::Binary]),
                    TypeSignature::Exact(vec![DataType::Null, DataType::Binary]),
                    TypeSignature::Exact(vec![DataType::Binary, DataType::Null]),
                    TypeSignature::Exact(vec![DataType::Null, DataType::Null]),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for ThetaIntersection {
    fn name(&self) -> &str {
        "theta_intersection"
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
        validate_binary_set_op_fields("theta_intersection", args.arg_fields, false)?;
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
        let ScalarFunctionArgs { args, .. } = args;
        if args.len() != 2 {
            return exec_err!(
                "theta_intersection requires 2 arguments, got {}",
                args.len()
            );
        }
        make_scalar_function(theta_intersection_inner, vec![])(&args)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ThetaDifference {
    signature: Signature,
}

impl Default for ThetaDifference {
    fn default() -> Self {
        Self::new()
    }
}

impl ThetaDifference {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Exact(vec![DataType::Binary, DataType::Binary]),
                    TypeSignature::Exact(vec![DataType::Null, DataType::Binary]),
                    TypeSignature::Exact(vec![DataType::Binary, DataType::Null]),
                    TypeSignature::Exact(vec![DataType::Null, DataType::Null]),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for ThetaDifference {
    fn name(&self) -> &str {
        "theta_difference"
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
        validate_binary_set_op_fields("theta_difference", args.arg_fields, false)?;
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
        let ScalarFunctionArgs { args, .. } = args;
        if args.len() != 2 {
            return exec_err!("theta_difference requires 2 arguments, got {}", args.len());
        }
        make_scalar_function(theta_difference_inner, vec![])(&args)
    }
}

fn theta_sketch_estimate_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    if matches!(args[0].data_type(), DataType::Null) {
        return Ok(new_null_array(&DataType::Int64, args[0].len()));
    }
    let sketches = as_binary_array(&args[0], "theta_sketch_estimate")?;
    let mut builder = Int64Builder::with_capacity(sketches.len());
    for row in 0..sketches.len() {
        if sketches.is_null(row) {
            builder.append_null();
        } else {
            builder.append_value(estimate_sketch(
                sketches.value(row),
                "theta_sketch_estimate",
            )?);
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn theta_union_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    if args
        .iter()
        .any(|arg| matches!(arg.data_type(), DataType::Null))
    {
        return Ok(new_null_array(&DataType::Binary, args[0].len()));
    }
    let left = as_binary_array(&args[0], "theta_union")?;
    let right = as_binary_array(&args[1], "theta_union")?;
    let lg_nom_entries = as_int32_array(&args[2], "theta_union")?;
    let mut builder = BinaryBuilder::new();
    for row in 0..left.len() {
        if left.is_null(row) || right.is_null(row) || lg_nom_entries.is_null(row) {
            builder.append_null();
        } else {
            let lg_nom_entries = validate_lg_nom_entries(lg_nom_entries.value(row), "theta_union")?;
            let value = union_sketch_bytes(
                left.value(row),
                right.value(row),
                lg_nom_entries,
                "theta_union",
            )?;
            builder.append_value(value);
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn theta_intersection_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    if args
        .iter()
        .any(|arg| matches!(arg.data_type(), DataType::Null))
    {
        return Ok(new_null_array(&DataType::Binary, args[0].len()));
    }
    let left = as_binary_array(&args[0], "theta_intersection")?;
    let right = as_binary_array(&args[1], "theta_intersection")?;
    let mut builder = BinaryBuilder::new();
    for row in 0..left.len() {
        if left.is_null(row) || right.is_null(row) {
            builder.append_null();
        } else {
            let value =
                intersect_sketch_bytes(left.value(row), right.value(row), "theta_intersection")?;
            builder.append_value(value);
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn theta_difference_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    if args
        .iter()
        .any(|arg| matches!(arg.data_type(), DataType::Null))
    {
        return Ok(new_null_array(&DataType::Binary, args[0].len()));
    }
    let left = as_binary_array(&args[0], "theta_difference")?;
    let right = as_binary_array(&args[1], "theta_difference")?;
    let mut builder = BinaryBuilder::new();
    for row in 0..left.len() {
        if left.is_null(row) || right.is_null(row) {
            builder.append_null();
        } else {
            let value =
                difference_sketch_bytes(left.value(row), right.value(row), "theta_difference")?;
            builder.append_value(value);
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn validate_binary_set_op_fields(
    function_name: &str,
    arg_fields: &[FieldRef],
    has_lg_nom_entries: bool,
) -> Result<()> {
    let (left, right, lg_nom_entries) = match arg_fields {
        [left, right] => (left, right, None),
        [left, right, lg] if has_lg_nom_entries => (left, right, Some(lg)),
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
    if let Some(lg) = lg_nom_entries
        && !matches!(lg.data_type(), DataType::Int32 | DataType::Null)
    {
        return exec_err!(
            "{function_name} requires an integer lgNomEntries argument, got {}",
            lg.data_type()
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

fn as_int32_array<'a>(array: &'a ArrayRef, function_name: &str) -> Result<&'a Int32Array> {
    array.as_any().downcast_ref::<Int32Array>().ok_or_else(|| {
        datafusion_common::DataFusionError::Internal(format!(
            "{function_name} expected Int32Array, got {}",
            array.data_type()
        ))
    })
}
