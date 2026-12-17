// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, ListArray, StructArray};
use arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion_common::cast::as_map_array;
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, exec_err, internal_err};
use datafusion_expr::{
    ArrayFunctionSignature, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl,
    Signature, TypeSignature, Volatility,
};
use datafusion_functions::utils::make_scalar_function;
use sail_common_datafusion::metadata::field_with_type_metadata;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MapEntries {
    signature: Signature,
}

impl Default for MapEntries {
    fn default() -> Self {
        Self::new()
    }
}

impl MapEntries {
    pub fn new() -> Self {
        Self {
            signature: Signature::new(
                TypeSignature::ArraySignature(ArrayFunctionSignature::MapArray),
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for MapEntries {
    fn name(&self) -> &str {
        "map_entries"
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
        let [map_field] = args.arg_fields else {
            return exec_err!("map_entries: expected one argument");
        };

        let DataType::Map(entries_field, _) = map_field.data_type() else {
            return exec_err!(
                "map_entries: expected map argument, got {:?}",
                map_field.data_type()
            );
        };

        let DataType::Struct(fields) = entries_field.data_type() else {
            return exec_err!(
                "map_entries: expected map entries struct, got {:?}",
                entries_field.data_type()
            );
        };
        let [key, value] = fields.as_ref() else {
            return exec_err!("map_entries: expected key and value fields");
        };
        let item_fields = Fields::from(vec![
            field_with_type_metadata(key.name(), key, key.is_nullable()),
            field_with_type_metadata(value.name(), value, value.is_nullable()),
        ]);

        Ok(Arc::new(Field::new(
            self.name(),
            DataType::List(Arc::new(Field::new_list_field(
                DataType::Struct(item_fields),
                false,
            ))),
            map_field.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let return_field = Arc::clone(&args.return_field);
        make_scalar_function(
            move |arrays| map_entries_inner(arrays, &return_field),
            vec![],
        )(&args.args)
    }
}

fn map_entries_inner(args: &[ArrayRef], return_field: &FieldRef) -> Result<ArrayRef> {
    let [map_arg] = take_function_args("map_entries", args)?;

    let map_array = match map_arg.data_type() {
        DataType::Map(_, _) => as_map_array(&map_arg)?,
        _ => return exec_err!("map_entries: expected map argument"),
    };

    if map_array.entries().null_count() > 0 {
        return exec_err!("map_entries: map entries cannot contain nulls");
    }

    let DataType::List(item_field) = return_field.data_type() else {
        return internal_err!(
            "map_entries: expected List return field, got {}",
            return_field.data_type()
        );
    };
    let DataType::Struct(entry_fields) = item_field.data_type() else {
        return internal_err!(
            "map_entries: expected Struct list element, got {}",
            item_field.data_type()
        );
    };

    let entries = StructArray::try_new(
        entry_fields.clone(),
        map_array.entries().columns().to_vec(),
        None,
    )?;

    Ok(Arc::new(ListArray::try_new(
        Arc::clone(item_field),
        map_array.offsets().clone(),
        Arc::new(entries),
        map_array.nulls().cloned(),
    )?))
}
