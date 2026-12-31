// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::arrow::datatypes::Schema;
use datafusion_common::cast::{as_list_array, as_map_array, as_string_array, as_struct_array};
use datafusion_common::{DataFusionError, Result, exec_err};
use sail_catalog::data_type::hive::CHAR_VARCHAR_TYPE_STRING;
use sail_common::spec::{DataType, Utf8Type};
use sail_sql_analyzer::data_type::parse_data_type;

/// Delta stores CHAR/VARCHAR as strings. The declared type, including any
/// nested widths, is attached to the top-level logical field.
#[derive(Default)]
pub(super) struct StringConstraints(Vec<(usize, String, DataType)>);

impl StringConstraints {
    pub(super) fn try_new(schema: &Schema) -> Result<Self> {
        let mut constraints = Vec::new();
        for (index, field) in schema.fields().iter().enumerate() {
            if let Some(raw) = field.metadata().get(CHAR_VARCHAR_TYPE_STRING) {
                let ty = parse_data_type(raw).map_err(|e| {
                    DataFusionError::Plan(format!("Invalid Delta type for {}: {e}", field.name()))
                })?;
                constraints.push((index, field.name().clone(), ty));
            }
        }
        Ok(Self(constraints))
    }

    pub(super) fn validate(&self, batch: &RecordBatch) -> Result<()> {
        for (index, name, ty) in &self.0 {
            let array = batch.column(*index).as_ref();
            for row in 0..array.len() {
                validate_value(name, ty, array, row)?;
            }
        }
        Ok(())
    }
}

fn validate_value(name: &str, ty: &DataType, array: &dyn Array, row: usize) -> Result<()> {
    if array.is_null(row) {
        return Ok(());
    }
    match ty {
        DataType::ConfiguredUtf8 {
            utf8_type: Utf8Type::Char { length } | Utf8Type::VarChar { length },
        } => {
            let value = as_string_array(array)?.value(row);
            if value.chars().nth(*length as usize).is_some() {
                return exec_err!(
                    "[DELTA_EXCEED_CHAR_VARCHAR_LIMIT] Value exceeds char/varchar type length limit {length} for column '{name}'"
                );
            }
        }
        DataType::Struct { fields } => {
            let values = as_struct_array(array)?;
            if fields.len() != values.num_columns() {
                return exec_err!("Invalid Delta CHAR/VARCHAR struct metadata for '{name}'");
            }
            for (field, column) in fields.iter().zip(values.columns()) {
                validate_value(name, &field.data_type, column.as_ref(), row)?;
            }
        }
        DataType::List { data_type, .. } => {
            let values = as_list_array(array)?;
            let offsets = values.value_offsets();
            for i in offsets[row]..offsets[row + 1] {
                validate_value(name, data_type, values.values().as_ref(), i as usize)?;
            }
        }
        DataType::Map {
            key_type,
            value_type,
            ..
        } => {
            let map = as_map_array(array)?;
            let offsets = map.value_offsets();
            for i in offsets[row]..offsets[row + 1] {
                validate_value(name, key_type, map.keys().as_ref(), i as usize)?;
                validate_value(name, value_type, map.values().as_ref(), i as usize)?;
            }
        }
        _ => {}
    }
    Ok(())
}
