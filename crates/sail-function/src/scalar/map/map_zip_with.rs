// SPDX-License-Identifier: Apache-2.0

/// Spark-compatible `map_zip_with(map1, map2, lambda)` higher-order function.
///
/// The lambda receives `(key, left_value, right_value)` for the union of keys.
/// Missing values are represented by typed nulls.
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, MapArray, StructArray, new_empty_array, new_null_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::{can_cast_types, cast_with_options, take};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion_common::cast::as_map_array;
use datafusion_common::format::DEFAULT_CAST_OPTIONS;
use datafusion_common::{Result, ScalarValue, exec_err, plan_err};
use datafusion_expr::{
    ColumnarValue, Expr, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature,
    HigherOrderUDFImpl, LambdaParametersProgress, ValueOrLambda, Volatility,
};
use sail_common::spec::{SAIL_MAP_FIELD_NAME, SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME};
use sail_common_datafusion::array::record_batch::cast_array_positionally_recursively_with_options;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::metadata::{coerced_type_field, field_with_type_metadata};
use sail_common_datafusion::time_truncate::{
    field_needs_time_truncation_for_coercion, truncate_array_time_to_field,
};
use sail_common_datafusion::type_coercion::binary_type_coercion::set_operation_coercion;

use crate::scalar::utils::lambda::{evaluate_lambda_rows, scatter_active_rows};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MapZipWith {
    signature: HigherOrderSignature,
    ansi_mode: bool,
    session_timezone: Arc<str>,
}

impl Default for MapZipWith {
    fn default() -> Self {
        Self::new(true, Arc::from("UTC"))
    }
}

impl MapZipWith {
    pub fn new(ansi_mode: bool, session_timezone: Arc<str>) -> Self {
        Self {
            signature: HigherOrderSignature::variadic_any(Volatility::Immutable),
            ansi_mode,
            session_timezone,
        }
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    fn zip_lambda_params(&self, left: &FieldRef, right: &FieldRef) -> Result<Vec<FieldRef>> {
        let (left_key, left_value, _) = map_fields(self.name(), left)?;
        let (right_key, right_value, _) = map_fields(self.name(), right)?;
        let key_type = common_map_key_type(
            self.name(),
            &left_key,
            &right_key,
            self.ansi_mode,
            &self.session_timezone,
        )?;
        let key_field = Arc::new(coerced_type_field(
            &Field::new(SAIL_MAP_KEY_FIELD_NAME, key_type, false),
            &[left_key.as_ref(), right_key.as_ref()],
        )?);
        Ok(vec![
            key_field,
            Arc::new(field_with_type_metadata(
                left_value.name(),
                left_value.as_ref(),
                true,
            )),
            Arc::new(field_with_type_metadata(
                right_value.name(),
                right_value.as_ref(),
                true,
            )),
        ])
    }
}

impl HigherOrderUDFImpl for MapZipWith {
    fn name(&self) -> &str {
        "map_zip_with"
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn short_circuits(&self) -> bool {
        true
    }

    fn conditional_arguments<'a>(
        &self,
        args: &'a [Expr],
    ) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        let [left, right, lambda] = args else {
            return None;
        };
        Some((vec![left], vec![right, lambda]))
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
    ) -> Result<LambdaParametersProgress> {
        match fields {
            [
                ValueOrLambda::Value(left),
                ValueOrLambda::Value(right),
                ValueOrLambda::Lambda(_),
            ] => Ok(LambdaParametersProgress::Complete(vec![
                self.zip_lambda_params(left, right)?,
            ])),
            [
                ValueOrLambda::Value(_),
                ValueOrLambda::Lambda(None),
                ValueOrLambda::Lambda(_),
            ] => {
                let dummy = Arc::new(Field::new("", DataType::Null, true));
                Ok(LambdaParametersProgress::Partial(vec![
                    Some(vec![dummy]),
                    None,
                ]))
            }
            [
                ValueOrLambda::Value(left),
                ValueOrLambda::Lambda(Some(right)),
                ValueOrLambda::Lambda(_),
            ] => {
                let dummy = Arc::new(Field::new("", DataType::Null, true));
                Ok(LambdaParametersProgress::Complete(vec![
                    vec![dummy],
                    self.zip_lambda_params(left, right)?,
                ]))
            }
            _ => plan_err!("{} expects map inputs and a lambda", self.name()),
        }
    }

    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        let (left, right, lambda) = map_zip_return_args(self.name(), args.arg_fields)?;
        let (left_key, _, _) = map_fields(self.name(), left)?;
        let (right_key, _, _) = map_fields(self.name(), right)?;
        let key_type = common_map_key_type(
            self.name(),
            &left_key,
            &right_key,
            self.ansi_mode,
            &self.session_timezone,
        )?;
        let key_field = coerced_type_field(
            &Field::new(SAIL_MAP_KEY_FIELD_NAME, key_type, false),
            &[left_key.as_ref(), right_key.as_ref()],
        )?;
        // DataFusion 56's `Expr::HigherOrderFunction::to_field` constructs lambda
        // fields without top-level metadata (`body.get_type()` + `body.nullable()`),
        // whereas physical planning keeps `body.return_field()`. Do not copy
        // `lambda.metadata()` here so logical and physical schemas stay identical.
        let value_field = Field::new(
            SAIL_MAP_VALUE_FIELD_NAME,
            lambda.data_type().clone(),
            lambda.is_nullable(),
        );
        let fields = Fields::from(vec![key_field, value_field]);
        Ok(Arc::new(Field::new(
            "",
            DataType::Map(
                Arc::new(Field::new(
                    SAIL_MAP_FIELD_NAME,
                    DataType::Struct(fields),
                    false,
                )),
                false,
            ),
            left.is_nullable()
                || unpacked_values_nullable(left.data_type())
                || right.is_nullable()
                || unpacked_values_nullable(right.data_type()),
        )))
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        let (left, right, lambda) = map_zip_args(self.name(), &args.args)?;
        let left_array = unpack_map_array(left.to_array(args.number_rows)?)?;
        let left_map = as_map_array(&left_array)?;
        let active_rows = (0..left_map.len())
            .filter(|row| left_map.nulls().is_none_or(|nulls| nulls.is_valid(*row)))
            .map(|row| row as u64)
            .collect::<Vec<_>>();
        if active_rows.is_empty() {
            return Ok(ColumnarValue::Array(new_null_array(
                args.return_type(),
                args.number_rows,
            )));
        }
        let right_array = match right {
            MapZipRight::Value(right) => right.to_array(args.number_rows)?,
            MapZipRight::Lambda(right) => {
                let right_active = evaluate_lambda_rows(right, &active_rows)?;
                scatter_active_rows(right_active, &active_rows, left_array.len())?
            }
        };
        let right_array = unpack_map_array(right_array)?;
        let right_map = as_map_array(&right_array)?;
        let inputs = build_lambda_inputs(
            self.name(),
            left_map,
            right_map,
            args.return_field.data_type(),
        )?;
        let DataType::Map(entries_field, ordered) = args.return_field.data_type() else {
            return exec_err!(
                "{} expected map return type, got {}",
                self.name(),
                args.return_field
            );
        };
        let DataType::Struct(fields) = entries_field.data_type() else {
            return exec_err!("{} expected map entries struct", self.name());
        };
        let [_, value_field] = fields.as_ref() else {
            return exec_err!(
                "{} expected map entries with key and value fields",
                self.name()
            );
        };
        let key_param = || Ok(Arc::clone(&inputs.keys));
        let left_param = || Ok(Arc::clone(&inputs.left_values));
        let right_param = || Ok(Arc::clone(&inputs.right_values));
        let params: [&dyn Fn() -> Result<ArrayRef>; 3] = [&key_param, &left_param, &right_param];
        let output_values = if inputs.keys.is_empty() {
            new_empty_array(value_field.data_type())
        } else {
            lambda
                .evaluate(&params, |arrays| repeat_captures(arrays, &inputs.offsets))?
                .into_array(inputs.keys.len())?
        };
        let values = if output_values.data_type() == value_field.data_type() {
            output_values
        } else {
            cast_and_truncate_to_field(&output_values, None, value_field)?
        };
        let entries = StructArray::try_new(fields.clone(), vec![inputs.keys, values], None)?;
        Ok(ColumnarValue::Array(Arc::new(MapArray::try_new(
            Arc::clone(entries_field),
            inputs.offsets,
            entries,
            inputs.nulls,
            *ordered,
        )?)))
    }

    fn coerce_value_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [left, right] = arg_types else {
            return plan_err!(
                "{} function requires 2 value arguments, got {}",
                self.name(),
                arg_types.len()
            );
        };
        let (left_key, _, _) = map_fields_from_type(self.name(), left, "first")?;
        let (right_key, _, _) = map_fields_from_type(self.name(), right, "second")?;
        let key_type = common_map_key_type(
            self.name(),
            &left_key,
            &right_key,
            self.ansi_mode,
            &self.session_timezone,
        )?;
        Ok(vec![
            map_type_with_key_type(self.name(), left, &key_type)?,
            map_type_with_key_type(self.name(), right, &key_type)?,
        ])
    }
}

enum MapZipRight<'a, V, L> {
    Value(&'a V),
    Lambda(&'a L),
}

fn map_zip_args<'a, V: std::fmt::Debug, L: std::fmt::Debug>(
    name: &str,
    args: &'a [ValueOrLambda<V, L>],
) -> Result<(&'a V, MapZipRight<'a, V, L>, &'a L)> {
    match args {
        [
            ValueOrLambda::Value(left),
            ValueOrLambda::Value(right),
            ValueOrLambda::Lambda(lambda),
        ] => Ok((left, MapZipRight::Value(right), lambda)),
        [
            ValueOrLambda::Value(left),
            ValueOrLambda::Lambda(right),
            ValueOrLambda::Lambda(lambda),
        ] => Ok((left, MapZipRight::Lambda(right), lambda)),
        _ => plan_err!("{name} expects two maps followed by a lambda"),
    }
}

fn map_zip_return_args<'a>(
    name: &str,
    args: &'a [ValueOrLambda<FieldRef, FieldRef>],
) -> Result<(&'a FieldRef, &'a FieldRef, &'a FieldRef)> {
    match args {
        [
            ValueOrLambda::Value(left),
            ValueOrLambda::Value(right),
            ValueOrLambda::Lambda(lambda),
        ]
        | [
            ValueOrLambda::Value(left),
            ValueOrLambda::Lambda(right),
            ValueOrLambda::Lambda(lambda),
        ] => Ok((left, right, lambda)),
        _ => plan_err!("{name} expects two maps followed by a lambda"),
    }
}

fn map_fields(name: &str, field: &FieldRef) -> Result<(FieldRef, FieldRef, bool)> {
    map_fields_from_type(name, field.data_type(), "argument")
}

fn unpack_map_array(array: ArrayRef) -> Result<ArrayRef> {
    let leaf = unwrap_dictionary_and_ree(array.data_type());
    if leaf == array.data_type() {
        Ok(array)
    } else {
        Ok(cast_with_options(&array, leaf, &DEFAULT_CAST_OPTIONS)?)
    }
}

fn map_fields_from_type(
    name: &str,
    data_type: &DataType,
    position: &str,
) -> Result<(FieldRef, FieldRef, bool)> {
    let DataType::Map(entries, ordered) = unwrap_dictionary_and_ree(data_type) else {
        return plan_err!("{name} expected a map as the {position} argument, got {data_type}");
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return plan_err!(
            "{name} expected map entries struct, got {}",
            entries.data_type()
        );
    };
    let field_refs = fields.iter().collect::<Vec<_>>();
    let [key, value] = field_refs.as_slice() else {
        return plan_err!("{name} expected map entries to contain key and value fields");
    };
    Ok((Arc::clone(key), Arc::clone(value), *ordered))
}

fn common_map_key_type(
    name: &str,
    left: &FieldRef,
    right: &FieldRef,
    ansi_mode: bool,
    session_timezone: &str,
) -> Result<DataType> {
    set_operation_coercion(
        unwrap_dictionary_and_ree(left.data_type()),
        unwrap_dictionary_and_ree(right.data_type()),
        ansi_mode,
        session_timezone,
    )
    .ok_or_else(|| {
        datafusion_common::DataFusionError::Plan(format!(
            "{name} expected maps with compatible key types, got {} and {}",
            left.data_type(),
            right.data_type()
        ))
    })
}

fn map_type_with_key_type(
    name: &str,
    data_type: &DataType,
    key_type: &DataType,
) -> Result<DataType> {
    let (key, value, ordered) = map_fields_from_type(name, data_type, "argument")?;
    let DataType::Map(entries, _) = unwrap_dictionary_and_ree(data_type) else {
        return plan_err!("{name} expected a map argument, got {data_type}");
    };
    let key = Arc::new(
        key.as_ref()
            .clone()
            .with_data_type(key_type.clone())
            .with_nullable(false),
    );
    let entries = Arc::new(
        entries
            .as_ref()
            .clone()
            .with_data_type(DataType::Struct(Fields::from(vec![key, value]))),
    );
    Ok(DataType::Map(entries, ordered))
}

struct MapLambdaInputs {
    keys: ArrayRef,
    left_values: ArrayRef,
    right_values: ArrayRef,
    offsets: OffsetBuffer<i32>,
    nulls: Option<NullBuffer>,
}

fn build_lambda_inputs(
    name: &str,
    left: &MapArray,
    right: &MapArray,
    return_type: &DataType,
) -> Result<MapLambdaInputs> {
    let left_rows = left.offsets().len() - 1;
    let right_rows = right.offsets().len() - 1;
    if left_rows != right_rows {
        return exec_err!(
            "{name} expected map arguments with the same row count, got {} and {}",
            left_rows,
            right_rows
        );
    }
    let DataType::Map(entries_field, _) = return_type else {
        return exec_err!("{name} expected map return type, got {return_type}");
    };
    let DataType::Struct(return_fields) = entries_field.data_type() else {
        return exec_err!("{name} expected map return entries struct");
    };
    let [key_field, _] = return_fields.as_ref() else {
        return exec_err!("{name} expected map return entries with key and value fields");
    };
    let left_src_key_field = left.entries().fields().first().map(AsRef::as_ref);
    let right_src_key_field = right.entries().fields().first().map(AsRef::as_ref);
    let left_value_type = left.values().data_type().clone();
    let right_value_type = right.values().data_type().clone();
    let mut keys = Vec::new();
    let mut left_values = Vec::new();
    let mut right_values = Vec::new();
    let mut offsets = vec![0i32];
    let mut current = 0i32;
    let row_count = left.offsets().len() - 1;
    let mut nulls = Vec::with_capacity(row_count);

    for row in 0..row_count {
        if left.nulls().is_some_and(|nulls| nulls.is_null(row))
            || right.nulls().is_some_and(|nulls| nulls.is_null(row))
        {
            nulls.push(false);
            offsets.push(current);
            continue;
        }
        nulls.push(true);
        let left_start = left.offsets()[row] as usize;
        let left_end = left.offsets()[row + 1] as usize;
        let right_start = right.offsets()[row] as usize;
        let right_end = right.offsets()[row + 1] as usize;
        let mut seen = HashSet::new();
        let mut left_by_key = HashMap::new();
        let mut right_by_key = HashMap::new();
        let mut row_keys = Vec::new();

        if left_end > left_start {
            let left_len = left_end - left_start;
            let left_keys = cast_and_truncate_to_field(
                &left.keys().slice(left_start, left_len),
                left_src_key_field,
                key_field,
            )?;
            if left_keys.null_count() > 0 {
                return exec_err!("[NULL_MAP_KEY] Cannot use null as map key.");
            }
            for offset in 0..left_len {
                let key = ScalarValue::try_from_array(&left_keys, offset)?.compacted();
                if seen.insert(key.clone()) {
                    row_keys.push(key.clone());
                    left_by_key.insert(key, left_start + offset);
                }
            }
        }
        if right_end > right_start {
            let right_len = right_end - right_start;
            let right_keys = cast_and_truncate_to_field(
                &right.keys().slice(right_start, right_len),
                right_src_key_field,
                key_field,
            )?;
            if right_keys.null_count() > 0 {
                return exec_err!("[NULL_MAP_KEY] Cannot use null as map key.");
            }
            for offset in 0..right_len {
                let key = ScalarValue::try_from_array(&right_keys, offset)?.compacted();
                right_by_key
                    .entry(key.clone())
                    .or_insert(right_start + offset);
                if seen.insert(key.clone()) {
                    row_keys.push(key);
                }
            }
        }

        for key in row_keys {
            let left_value = left_by_key
                .get(&key)
                .map(|index| ScalarValue::try_from_array(left.values(), *index))
                .transpose()?
                .unwrap_or(ScalarValue::try_new_null(&left_value_type)?);
            let right_value = right_by_key
                .get(&key)
                .map(|index| ScalarValue::try_from_array(right.values(), *index))
                .transpose()?
                .unwrap_or(ScalarValue::try_new_null(&right_value_type)?);
            keys.push(key);
            left_values.push(left_value);
            right_values.push(right_value);
            current = current.checked_add(1).ok_or_else(|| {
                datafusion_common::DataFusionError::Execution(
                    "map_zip_with map is too large".to_owned(),
                )
            })?;
        }
        offsets.push(current);
    }

    Ok(MapLambdaInputs {
        keys: scalar_values_to_field_array(keys, key_field)?,
        left_values: scalar_values_to_array(left_values, &left_value_type)?,
        right_values: scalar_values_to_array(right_values, &right_value_type)?,
        offsets: OffsetBuffer::new(offsets.into()),
        nulls: Some(NullBuffer::from(nulls)),
    })
}

fn scalar_values_to_field_array(values: Vec<ScalarValue>, field: &Field) -> Result<ArrayRef> {
    if values.is_empty() {
        Ok(new_empty_array(field.data_type()))
    } else {
        let array = ScalarValue::iter_to_array(values)?;
        cast_and_truncate_to_field(&array, Some(field), field)
    }
}

fn scalar_values_to_array(values: Vec<ScalarValue>, data_type: &DataType) -> Result<ArrayRef> {
    if values.is_empty() {
        Ok(new_empty_array(data_type))
    } else {
        cast_array(ScalarValue::iter_to_array(values)?, data_type)
    }
}

fn cast_array(array: ArrayRef, data_type: &DataType) -> Result<ArrayRef> {
    if array.data_type() == data_type {
        Ok(array)
    } else if can_cast_types(array.data_type(), data_type) {
        Ok(cast_with_options(&array, data_type, &DEFAULT_CAST_OPTIONS)?)
    } else {
        cast_array_positionally_recursively_with_options(&array, data_type, &DEFAULT_CAST_OPTIONS)
    }
}

fn cast_and_truncate_to_field(
    array: &ArrayRef,
    src_field: Option<&Field>,
    target_field: &Field,
) -> Result<ArrayRef> {
    let target_type = target_field.data_type();
    let leaf = unwrap_dictionary_and_ree(array.data_type());
    let unpacked = if leaf != array.data_type()
        && !matches!(
            target_type,
            DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
        ) {
        cast_with_options(array, leaf, &DEFAULT_CAST_OPTIONS)?
    } else {
        Arc::clone(array)
    };
    let casted = cast_array(unpacked, target_type)?;
    if field_needs_time_truncation_for_coercion(src_field, target_field) {
        truncate_array_time_to_field(&casted, target_field)
    } else {
        Ok(casted)
    }
}

fn repeat_captures(arrays: &[ArrayRef], offsets: &OffsetBuffer<i32>) -> Result<Vec<ArrayRef>> {
    let indices = offsets_to_row_indices(offsets);
    arrays
        .iter()
        .map(|array| Ok(take(array, &indices, None)?))
        .collect()
}

fn offsets_to_row_indices(offsets: &OffsetBuffer<i32>) -> datafusion::arrow::array::UInt32Array {
    let total = offsets.last() as usize;
    let mut indices = Vec::with_capacity(total);
    for row in 0..offsets.len() - 1 {
        indices.extend(std::iter::repeat_n(
            row as u32,
            (offsets[row + 1] - offsets[row]) as usize,
        ));
    }
    datafusion::arrow::array::UInt32Array::from(indices)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{Int32Array, StringArray};
    use datafusion_expr::HigherOrderReturnFieldArgs;

    use super::*;

    fn string_i32_map(keys: Vec<&str>, values: Vec<i32>, lengths: Vec<usize>) -> MapArray {
        let fields = Fields::from(vec![
            Field::new(SAIL_MAP_KEY_FIELD_NAME, DataType::Utf8, false),
            Field::new(SAIL_MAP_VALUE_FIELD_NAME, DataType::Int32, true),
        ]);
        let entries = StructArray::try_new(
            fields.clone(),
            vec![
                Arc::new(StringArray::from(keys)),
                Arc::new(Int32Array::from(values)),
            ],
            None,
        )
        .unwrap();
        MapArray::try_new(
            Arc::new(Field::new(
                SAIL_MAP_FIELD_NAME,
                DataType::Struct(fields),
                false,
            )),
            OffsetBuffer::from_lengths(lengths),
            entries,
            None,
            false,
        )
        .unwrap()
    }

    fn return_type() -> DataType {
        DataType::Map(
            Arc::new(Field::new(
                SAIL_MAP_FIELD_NAME,
                DataType::Struct(Fields::from(vec![
                    Field::new(SAIL_MAP_KEY_FIELD_NAME, DataType::Utf8, false),
                    Field::new(SAIL_MAP_VALUE_FIELD_NAME, DataType::Int32, true),
                ])),
                false,
            )),
            false,
        )
    }

    #[test]
    fn map_zip_with_does_not_claim_union_keys_are_sorted() -> Result<()> {
        let DataType::Map(entries, _) = return_type() else {
            return exec_err!("test map type is not a map");
        };
        let sorted_map = Arc::new(Field::new("map", DataType::Map(entries, true), true));
        let fields = [
            ValueOrLambda::Value(Arc::clone(&sorted_map)),
            ValueOrLambda::Lambda(Arc::clone(&sorted_map)),
            ValueOrLambda::Lambda(Arc::new(Field::new("", DataType::Int32, true))),
        ];
        let scalar_arguments = [None, None, None];
        let result = MapZipWith::new(false, Arc::from("UTC")).return_field_from_args(
            HigherOrderReturnFieldArgs {
                arg_fields: &fields,
                scalar_arguments: &scalar_arguments,
            },
        )?;
        let DataType::Map(_, sorted) = result.data_type() else {
            return exec_err!("map_zip_with return type is not a map");
        };
        assert!(!sorted);
        Ok(())
    }

    #[test]
    fn widens_map_keys_according_to_ansi_mode() -> Result<()> {
        let left = Arc::new(Field::new("key", DataType::Utf8, false));
        let right = Arc::new(Field::new("key", DataType::Int32, false));

        assert_eq!(
            common_map_key_type("map_zip_with", &left, &right, false, "UTC")?,
            DataType::Utf8
        );
        assert_eq!(
            common_map_key_type("map_zip_with", &left, &right, true, "UTC")?,
            DataType::Int64
        );
        Ok(())
    }

    #[test]
    fn builds_union_inputs_with_typed_nulls() -> Result<()> {
        let left = string_i32_map(vec!["a", "b"], vec![1, 2], vec![2]);
        let right = string_i32_map(vec!["b", "c"], vec![3, 4], vec![2]);
        let inputs = build_lambda_inputs("map_zip_with", &left, &right, &return_type())?;

        assert_eq!(inputs.offsets.as_ref(), &[0, 3]);
        assert_eq!(inputs.nulls.unwrap().iter().collect::<Vec<_>>(), vec![true]);
        assert_eq!(
            inputs.keys.as_any().downcast_ref::<StringArray>().unwrap(),
            &StringArray::from(vec!["a", "b", "c"])
        );
        assert_eq!(
            inputs
                .left_values
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap(),
            &Int32Array::from(vec![Some(1), Some(2), None])
        );
        assert_eq!(
            inputs
                .right_values
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap(),
            &Int32Array::from(vec![None, Some(3), Some(4)])
        );
        Ok(())
    }

    #[test]
    fn preserves_left_key_order_then_appends_right_only_keys() -> Result<()> {
        let left = string_i32_map(vec!["a", "c"], vec![1, 3], vec![2]);
        let right = string_i32_map(vec!["b", "c"], vec![2, 4], vec![2]);
        let inputs = build_lambda_inputs("map_zip_with", &left, &right, &return_type())?;

        assert_eq!(
            inputs.keys.as_any().downcast_ref::<StringArray>().unwrap(),
            &StringArray::from(vec!["a", "c", "b"])
        );
        Ok(())
    }

    #[test]
    fn keeps_first_duplicate_key() -> Result<()> {
        let left = string_i32_map(vec!["a", "a"], vec![1, 99], vec![2]);
        let right = string_i32_map(vec!["a", "a"], vec![2, 88], vec![2]);
        let inputs = build_lambda_inputs("map_zip_with", &left, &right, &return_type())?;

        assert_eq!(inputs.offsets.as_ref(), &[0, 1]);
        assert_eq!(
            inputs.keys.as_any().downcast_ref::<StringArray>().unwrap(),
            &StringArray::from(vec!["a"])
        );
        assert_eq!(
            inputs
                .left_values
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap(),
            &Int32Array::from(vec![1])
        );
        assert_eq!(
            inputs
                .right_values
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap(),
            &Int32Array::from(vec![2])
        );
        Ok(())
    }
}
