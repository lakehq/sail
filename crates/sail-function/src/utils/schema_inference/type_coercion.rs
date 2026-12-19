// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use datafusion_common::{Result, plan_err};
use sail_common::spec::{SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use super::validation::validate_args_len;

pub(crate) fn coerce_types(
    name: &str,
    arg_types: &[DataType],
    allow_null: bool,
) -> Result<Vec<DataType>> {
    validate_args_len(name, arg_types)?;
    let Some(first) = arg_types.first() else {
        return plan_err!("For function `{name}` found invalid arg types: {arg_types:?}");
    };
    let first_leaf = unwrap_dictionary_and_ree(first);
    if !(first_leaf.is_string() || allow_null && first_leaf.is_null()) {
        return plan_err!("For function `{name}` found invalid arg types: {arg_types:?}");
    }
    let mut types = vec![DataType::Utf8];
    if let Some(options) = arg_types.get(1) {
        let options_leaf = unwrap_dictionary_and_ree(options);
        let coerced_options = match options_leaf {
            DataType::Null if allow_null => DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new(SAIL_MAP_KEY_FIELD_NAME, DataType::Utf8, false),
                            Field::new(SAIL_MAP_VALUE_FIELD_NAME, DataType::Utf8, true),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            ),
            DataType::Map(field, _) => match field.data_type() {
                DataType::Struct(fields)
                    if fields.len() == 2
                        && fields.first().is_some_and(|k| {
                            unwrap_dictionary_and_ree(k.data_type()).is_string()
                        })
                        && fields.get(1).is_some_and(|v| {
                            let leaf = unwrap_dictionary_and_ree(v.data_type());
                            leaf.is_string() || leaf.is_null()
                        }) =>
                {
                    options_leaf.clone()
                }
                _ => {
                    return plan_err!(
                        "For function `{name}`, the options map keys/values should both be type string"
                    );
                }
            },
            _ => {
                return plan_err!(
                    "For function `{name}` found invalid options arg type: {options:?}"
                );
            }
        };
        types.push(coerced_options);
    }
    Ok(types)
}
