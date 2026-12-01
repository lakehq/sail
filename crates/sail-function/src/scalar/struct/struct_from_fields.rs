// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, StructArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion_common::{Result, exec_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};

pub fn to_struct_array(
    args: &[ArrayRef],
    field_names: &[String],
    arg_fields: &[FieldRef],
) -> Result<ArrayRef> {
    if args.is_empty() {
        return exec_err!("struct requires at least one argument");
    }
    if args.len() != field_names.len() || args.len() != arg_fields.len() {
        return exec_err!(
            "struct: mismatched lengths: args={}, field_names={}, arg_fields={}",
            args.len(),
            field_names.len(),
            arg_fields.len()
        );
    }

    let mut fields = Vec::with_capacity(args.len());
    let mut arrays = Vec::with_capacity(args.len());
    for ((arg, field_name), arg_field) in args.iter().zip(field_names.iter()).zip(arg_fields.iter())
    {
        fields.push(Arc::new(
            Field::new(
                field_name.as_str(),
                arg.data_type().clone(),
                arg_field.is_nullable(),
            )
            .with_metadata(arg_field.metadata().clone()),
        ));
        arrays.push(arg.clone());
    }

    Ok(Arc::new(StructArray::try_new(fields.into(), arrays, None)?))
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StructFromFields {
    signature: Signature,
    field_names: Vec<String>,
}

impl StructFromFields {
    pub fn new(field_names: Vec<String>) -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Nullary, TypeSignature::VariadicAny],
                Volatility::Immutable,
            ),
            field_names,
        }
    }

    pub fn field_names(&self) -> &[String] {
        &self.field_names
    }
}

impl ScalarUDFImpl for StructFromFields {
    fn name(&self) -> &str {
        "struct"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        datafusion_common::internal_err!(
            "{}: `return_type` should not be called; `return_field_from_args` is used instead",
            self.name()
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let fields: Vec<Field> = args
            .arg_fields
            .iter()
            .zip(self.field_names.iter())
            .map(|(arg_field, field_name)| {
                Field::new(
                    field_name.clone(),
                    arg_field.data_type().clone(),
                    arg_field.is_nullable(),
                )
                .with_metadata(arg_field.metadata().clone())
            })
            .collect();

        // The struct value itself is never NULL — only child fields may be.
        // StructArray::try_new() creates no null bitmap, and Spark's struct()
        // always returns non-nullable.
        let struct_type = DataType::Struct(Fields::from(fields));
        Ok(Arc::new(Field::new(self.name(), struct_type, false)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            number_rows,
            return_field,
            ..
        } = args;
        let arg_fields = match return_field.data_type() {
            DataType::Struct(fields) => fields.iter().cloned().collect::<Vec<_>>(),
            other => return exec_err!("struct: expected struct return field, got {}", other),
        };
        // With no child arrays, Arrow cannot infer the output batch length.
        if args.is_empty() {
            return Ok(ColumnarValue::Array(Arc::new(
                StructArray::new_empty_fields(number_rows, None),
            )));
        }
        let arrays = ColumnarValue::values_to_arrays(&args)?;
        Ok(ColumnarValue::Array(to_struct_array(
            arrays.as_slice(),
            self.field_names.as_slice(),
            arg_fields.as_slice(),
        )?))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Int32Array;

    use super::*;

    #[test]
    fn to_struct_array_rejects_nulls_for_non_nullable_field_without_panicking() -> Result<()> {
        let arg: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None]));
        let field = Arc::new(Field::new("c", DataType::Int32, false));
        let Err(err) = to_struct_array(&[arg], &["c".to_string()], &[field]) else {
            return exec_err!("expected non-nullable struct field to reject nulls");
        };
        assert!(err.to_string().contains("non-nullable"));
        Ok(())
    }
}
