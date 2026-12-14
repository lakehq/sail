// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray,
    UInt32Array,
};
use arrow::buffer::OffsetBuffer;
use arrow::compute::take;
use arrow::datatypes::{DataType, FieldRef};
use arrow::row::{RowConverter, SortField};
use datafusion_common::utils::take_function_args;
use datafusion_common::{DataFusionError, Result, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_functions::utils::make_scalar_function;
use sail_common_datafusion::metadata::field_with_type_metadata;

/// Recursively sorts entries of any `Map` arrays (including maps nested inside structs,
/// lists, or other maps) so logically equal maps produce identical comparison keys.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct CanonicalizeMap {
    signature: Signature,
}

impl Default for CanonicalizeMap {
    fn default() -> Self {
        Self::new()
    }
}

impl CanonicalizeMap {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }

    /// Returns `true` if `data_type` is a `Map` or recursively contains a `Map`.
    pub fn contains_map(data_type: &DataType) -> bool {
        match data_type {
            DataType::Map(_, _) => true,
            DataType::Struct(fields) => fields.iter().any(|f| Self::contains_map(f.data_type())),
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _) => Self::contains_map(field.data_type()),
            _ => false,
        }
    }
}

impl ScalarUDFImpl for CanonicalizeMap {
    fn name(&self) -> &str {
        "canonicalize_map"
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
        let [field] = args.arg_fields else {
            return exec_err!("canonicalize_map: expected one argument");
        };
        Ok(Arc::new(field_with_type_metadata(
            self.name(),
            field,
            field.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        make_scalar_function(canonicalize_map_inner, vec![])(&args.args)
    }
}

fn canonicalize_map_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    let [array] = take_function_args("canonicalize_map", args)?;
    canonicalize_array(array)
}

fn canonicalize_array(array: &ArrayRef) -> Result<ArrayRef> {
    if !CanonicalizeMap::contains_map(array.data_type()) {
        return Ok(Arc::clone(array));
    }

    match array.data_type() {
        DataType::Map(entries_field, ordered) => {
            let map_array = array
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(|| DataFusionError::Internal("expected MapArray".to_string()))?;
            let entries_ref: ArrayRef = Arc::new(map_array.entries().clone());
            let canonical_entries = canonicalize_array(&entries_ref)?;

            let converter =
                RowConverter::new(vec![SortField::new(canonical_entries.data_type().clone())])
                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
            let rows = converter
                .convert_columns(&[Arc::clone(&canonical_entries)])
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

            let offsets = map_array.offsets();
            let base_offset = offsets[0] as usize;
            let end_offset = offsets[map_array.len()] as usize;
            let total_entries = end_offset.saturating_sub(base_offset);
            let mut take_indices = Vec::with_capacity(total_entries);
            let mut lengths = Vec::with_capacity(map_array.len());
            let mut slice_indices = Vec::new();
            for row_idx in 0..map_array.len() {
                let start = offsets[row_idx] as usize;
                let end = offsets[row_idx + 1] as usize;
                lengths.push(end - start);
                slice_indices.clear();
                slice_indices.extend(start..end);
                slice_indices.sort_by(|&a, &b| rows.row(a).cmp(&rows.row(b)));
                for &idx in &slice_indices {
                    let idx_u32 = u32::try_from(idx).map_err(|_| {
                        DataFusionError::Execution("map entry index overflowed u32".to_string())
                    })?;
                    take_indices.push(idx_u32);
                }
            }
            let index_array = UInt32Array::from(take_indices);
            let sorted_entries = take(&canonical_entries, &index_array, None)
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
            let sorted_struct = sorted_entries
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("expected StructArray after take".to_string())
                })?
                .clone();
            let rebased_offsets = OffsetBuffer::<i32>::from_lengths(lengths);
            let result = MapArray::try_new(
                Arc::clone(entries_field),
                rebased_offsets,
                sorted_struct,
                map_array.nulls().cloned(),
                *ordered,
            )
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
            Ok(Arc::new(result))
        }
        DataType::Struct(fields) => {
            let struct_array = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| DataFusionError::Internal("expected StructArray".to_string()))?;
            let columns = struct_array
                .columns()
                .iter()
                .map(canonicalize_array)
                .collect::<Result<Vec<_>>>()?;
            let result =
                StructArray::try_new(fields.clone(), columns, struct_array.nulls().cloned())
                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
            Ok(Arc::new(result))
        }
        DataType::List(field) => {
            let list_array = array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| DataFusionError::Internal("expected ListArray".to_string()))?;
            let values = canonicalize_array(list_array.values())?;
            let result = ListArray::try_new(
                Arc::clone(field),
                list_array.offsets().clone(),
                values,
                list_array.nulls().cloned(),
            )
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
            Ok(Arc::new(result))
        }
        DataType::LargeList(field) => {
            let list_array = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| DataFusionError::Internal("expected LargeListArray".to_string()))?;
            let values = canonicalize_array(list_array.values())?;
            let result = LargeListArray::try_new(
                Arc::clone(field),
                list_array.offsets().clone(),
                values,
                list_array.nulls().cloned(),
            )
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
            Ok(Arc::new(result))
        }
        DataType::FixedSizeList(field, size) => {
            let list_array = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("expected FixedSizeListArray".to_string())
                })?;
            let values = canonicalize_array(list_array.values())?;
            let result = FixedSizeListArray::try_new(
                Arc::clone(field),
                *size,
                values,
                list_array.nulls().cloned(),
            )
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
            Ok(Arc::new(result))
        }
        _ => Ok(Arc::clone(array)),
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::{Field, Fields};

    use super::*;

    #[test]
    fn canonicalizes_sliced_map_array() {
        let keys = Arc::new(StringArray::from(vec!["b", "a", "d", "c"])) as ArrayRef;
        let values = Arc::new(Int32Array::from(vec![2, 1, 4, 3])) as ArrayRef;
        let fields = Fields::from(vec![
            Field::new("keys", DataType::Utf8, false),
            Field::new("values", DataType::Int32, true),
        ]);
        let entries = StructArray::try_new(fields.clone(), vec![keys, values], None).unwrap();
        let entries_field = Arc::new(Field::new("entries", DataType::Struct(fields), false));
        let map = MapArray::try_new(
            entries_field,
            OffsetBuffer::from_lengths([2, 2]),
            entries,
            None,
            false,
        )
        .unwrap();

        let sliced: ArrayRef = Arc::new(map.slice(1, 1));
        let canonical = canonicalize_array(&sliced).unwrap();
        let canonical_map = canonical.as_any().downcast_ref::<MapArray>().unwrap();
        assert_eq!(canonical_map.len(), 1);
        let out_keys = canonical_map
            .keys()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let out_vals = canonical_map
            .values()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(
            out_keys.iter().collect::<Vec<_>>(),
            vec![Some("c"), Some("d")]
        );
        assert_eq!(out_vals.iter().collect::<Vec<_>>(), vec![Some(3), Some(4)]);
    }
}
