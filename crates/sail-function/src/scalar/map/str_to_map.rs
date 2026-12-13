// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, internal_err};
use datafusion_expr::function::Hint;
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use datafusion_functions::utils::make_scalar_function;
use sail_common::spec::{SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME};

use crate::scalar::map::utils::{
    map_from_keys_values_offsets_nulls, map_type_from_key_value_types,
};
use crate::scalar::string::split::{Split, parse_regex, split_to_array};

/// Spark-compatible `str_to_map` expression
/// <https://spark.apache.org/docs/latest/api/sql/index.html#str_to_map>
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct StrToMap {
    signature: Signature,
    last_value_wins: bool,
}

impl StrToMap {
    pub fn new(last_value_wins: bool) -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Exact(vec![DataType::Utf8, DataType::Utf8, DataType::Utf8]),
                    TypeSignature::Exact(vec![DataType::Utf8View, DataType::Utf8, DataType::Utf8]),
                    TypeSignature::Exact(vec![DataType::LargeUtf8, DataType::Utf8, DataType::Utf8]),
                ],
                Volatility::Immutable,
            ),
            last_value_wins,
        }
    }

    pub fn last_value_wins(&self) -> bool {
        self.last_value_wins
    }
}

impl ScalarUDFImpl for StrToMap {
    fn name(&self) -> &str {
        "str_to_map"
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
        let nullable = args
            .arg_fields
            .iter()
            .any(|f| f.is_nullable() || f.data_type().is_null());
        Ok(Arc::new(Field::new(
            self.name(),
            map_type_from_key_value_types(&DataType::Utf8, &DataType::Utf8),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: datafusion_expr::ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [strs, pair_delims, key_value_delims] = take_function_args("str_to_map", args.args)?;
        let [strs_field, pair_delims_field, _] = take_function_args("str_to_map", args.arg_fields)?;
        let split_func = Split::new();

        let args_for_split = vec![strs, pair_delims];
        let fields_for_split = vec![strs_field, pair_delims_field];
        let scalars_for_split = args_for_split
            .iter()
            .map(|arg| match arg {
                ColumnarValue::Scalar(scalar) => Some(scalar),
                _ => None,
            })
            .collect::<Vec<_>>();
        let split_return_field = split_func.return_field_from_args(ReturnFieldArgs {
            arg_fields: fields_for_split.as_slice(),
            scalar_arguments: scalars_for_split.as_slice(),
        })?;

        let split_result = split_func.invoke_with_args(ScalarFunctionArgs {
            args: args_for_split,
            arg_fields: fields_for_split,
            number_rows: args.number_rows,
            return_field: split_return_field,
            config_options: args.config_options,
        })?;

        let last_value_wins = self.last_value_wins;
        make_scalar_function(
            move |args| str_to_map_inner(args, last_value_wins),
            vec![Hint::Pad, Hint::AcceptsSingular],
        )(&[split_result, key_value_delims])
    }
}

fn str_to_map_inner(args: &[ArrayRef], last_value_wins: bool) -> Result<ArrayRef> {
    let [pair_strs, key_value_delims] = take_function_args("str_to_map", args)?;
    let pair_lists = pair_strs.as_list::<i32>();
    match (
        pair_lists.values().as_any().downcast_ref::<StringArray>(),
        key_value_delims.as_any().downcast_ref::<StringArray>(),
    ) {
        (Some(pair_strs), Some(key_value_delim_strs)) => {
            let pair_offsets = pair_lists.offsets().as_ref();
            let result_row_cnt = pair_offsets.last().cloned().unwrap_or(0) as usize;
            let mut keys = Vec::with_capacity(result_row_cnt);
            let mut values = Vec::with_capacity(result_row_cnt);

            let key_value_delim_scalar = (key_value_delim_strs.len() == 1
                && key_value_delim_strs.is_valid(0))
            .then(|| parse_regex(key_value_delim_strs.value(0)))
            .transpose()?;

            for rn in 0..pair_offsets.len() - 1 {
                if pair_lists.is_null(rn) {
                    continue;
                }
                let key_value_delim = key_value_delim_scalar.as_ref().map_or_else(
                    || parse_regex(key_value_delim_strs.value(rn)),
                    |delim| Ok(delim.clone()),
                )?;

                for pair_rn in pair_offsets[rn]..pair_offsets[rn + 1] {
                    let pair = pair_strs.value(pair_rn as usize);
                    let key_value = split_to_array(pair, &key_value_delim, 2)?;
                    keys.push(key_value.first().cloned().flatten());
                    values.push(key_value.get(1).cloned().flatten());
                }
            }

            let create_list_array = |values: Vec<Option<String>>, name: &str, nullable: bool| {
                Arc::new(ListArray::new(
                    Arc::new(Field::new(name, DataType::Utf8, nullable)),
                    pair_lists.offsets().clone(),
                    Arc::new(StringArray::from_iter(values)),
                    pair_lists.nulls().cloned(),
                ))
            };

            let keys = create_list_array(keys, SAIL_MAP_KEY_FIELD_NAME, false);
            let values = create_list_array(values, SAIL_MAP_VALUE_FIELD_NAME, true);

            map_from_keys_values_offsets_nulls(
                keys.values(),
                values.values(),
                keys.offsets(),
                values.offsets(),
                keys.nulls(),
                values.nulls(),
                last_value_wins,
                &map_type_from_key_value_types(&DataType::Utf8, &DataType::Utf8),
            )
        }
        _ => internal_err!("str_to_map: failed to downcast arguments to StringArrays"),
    }
}
