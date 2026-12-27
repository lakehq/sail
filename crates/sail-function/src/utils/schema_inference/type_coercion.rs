// SPDX-License-Identifier: Apache-2.0

use arrow::datatypes::DataType;
use datafusion_common::{Result, plan_err};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use super::validation::validate_args_len;
use crate::scalar::utils::structured::coerce_string_options_map;

pub(crate) fn coerce_types(
    name: &str,
    arg_types: &[DataType],
    allow_null: bool,
) -> Result<Vec<DataType>> {
    validate_args_len(name, arg_types)?;
    let Some(first) = arg_types.first().map(unwrap_dictionary_and_ree) else {
        return plan_err!("For function `{name}` found invalid arg types: {arg_types:?}");
    };
    if !(first.is_string() || allow_null && first.is_null()) {
        return plan_err!("For function `{name}` found invalid arg types: {arg_types:?}");
    }
    let mut types = vec![DataType::Utf8];
    if let Some(options) = arg_types.get(1) {
        if !allow_null && unwrap_dictionary_and_ree(options).is_null() {
            return plan_err!("For function `{name}` found invalid options arg type: {options:?}");
        }
        types.push(coerce_string_options_map(options, name)?);
    }
    Ok(types)
}
