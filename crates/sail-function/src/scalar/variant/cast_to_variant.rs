// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, FixedSizeListArray, LargeListArray, LargeListViewArray, ListArray,
    ListViewArray, StructArray,
};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Field, Fields};
use datafusion::error::Result;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::scalar::ScalarValue;
use datafusion_common::{exec_datafusion_err, exec_err, internal_err};
use parquet_variant::VariantBuilderExt;
use parquet_variant_compute::{
    VariantArray, VariantArrayBuilder, VariantType, cast_to_variant, unshred_variant,
};
use sail_common_datafusion::data_type::{
    unpacked_values_nullable, unwrap_dictionary_and_ree, unwrap_encoded_field,
};
use sail_common_datafusion::variant::{
    VARIANT_VALUE_FIELD_NAME, is_marked_variant_storage_type, is_shredded_variant_storage_type,
    is_variant_storage_field, variant_metadata_field,
};

use super::parse_json::convert_variant_binaryview_to_binary;
use crate::scalar::datetime::utils::common::unpack_array_if_encoded;

fn list_contains_variant(field: &Field) -> bool {
    let unwrapped = unwrap_encoded_field(field);
    match unwrapped.data_type() {
        DataType::List(elem)
        | DataType::LargeList(elem)
        | DataType::FixedSizeList(elem, _)
        | DataType::ListView(elem)
        | DataType::LargeListView(elem) => {
            let unwrapped_elem = unwrap_encoded_field(elem);
            is_variant_storage_field(&unwrapped_elem) || list_contains_variant(&unwrapped_elem)
        }
        _ => false,
    }
}

enum VariantListSource {
    Variant(VariantArray),
    List {
        array: ListArray,
        values: Box<VariantListSource>,
    },
    LargeList {
        array: LargeListArray,
        values: Box<VariantListSource>,
    },
    FixedSizeList {
        array: FixedSizeListArray,
        values: Box<VariantListSource>,
    },
    ListView {
        array: ListViewArray,
        values: Box<VariantListSource>,
    },
    LargeListView {
        array: LargeListViewArray,
        values: Box<VariantListSource>,
    },
}

impl VariantListSource {
    fn try_new(field: &Field, arr: &ArrayRef) -> Result<Self> {
        let unwrapped_field = unwrap_encoded_field(field);
        let unpacked = unpack_array_if_encoded(arr)?;
        if is_variant_storage_field(&unwrapped_field) {
            return Ok(Self::Variant(VariantArray::try_new(unpacked.as_ref())?));
        }
        match unwrapped_field.data_type() {
            DataType::List(elem) => {
                let array = unpacked
                    .as_list_opt::<i32>()
                    .cloned()
                    .ok_or_else(|| exec_datafusion_err!("expected ListArray"))?;
                let values = Box::new(Self::try_new(elem, array.values())?);
                Ok(Self::List { array, values })
            }
            DataType::LargeList(elem) => {
                let array = unpacked
                    .as_list_opt::<i64>()
                    .cloned()
                    .ok_or_else(|| exec_datafusion_err!("expected LargeListArray"))?;
                let values = Box::new(Self::try_new(elem, array.values())?);
                Ok(Self::LargeList { array, values })
            }
            DataType::FixedSizeList(elem, _) => {
                let array = unpacked
                    .as_fixed_size_list_opt()
                    .cloned()
                    .ok_or_else(|| exec_datafusion_err!("expected FixedSizeListArray"))?;
                let values = Box::new(Self::try_new(elem, array.values())?);
                Ok(Self::FixedSizeList { array, values })
            }
            DataType::ListView(elem) => {
                let array = unpacked
                    .as_list_view_opt::<i32>()
                    .cloned()
                    .ok_or_else(|| exec_datafusion_err!("expected ListViewArray"))?;
                let values = Box::new(Self::try_new(elem, array.values())?);
                Ok(Self::ListView { array, values })
            }
            DataType::LargeListView(elem) => {
                let array = unpacked
                    .as_list_view_opt::<i64>()
                    .cloned()
                    .ok_or_else(|| exec_datafusion_err!("expected LargeListViewArray"))?;
                let values = Box::new(Self::try_new(elem, array.values())?);
                Ok(Self::LargeListView { array, values })
            }
            other => exec_err!("cannot cast {other} to VARIANT"),
        }
    }

    fn append_row(&self, row: usize, builder: &mut impl VariantBuilderExt) -> Result<()> {
        match self {
            Self::Variant(variants) => {
                if variants.is_null(row) {
                    builder.append_null();
                } else {
                    builder.append_value(variants.value(row));
                }
                Ok(())
            }
            Self::List { array, values } => {
                if array.is_null(row) {
                    builder.append_null();
                } else {
                    let mut list = builder.try_new_list()?;
                    let offsets = array.value_offsets();
                    let (Some(&start), Some(&end)) = (offsets.get(row), offsets.get(row + 1))
                    else {
                        return exec_err!("ListArray offset {row} out of bounds");
                    };
                    for i in (start as usize)..(end as usize) {
                        values.append_row(i, &mut list)?;
                    }
                    list.finish();
                }
                Ok(())
            }
            Self::LargeList { array, values } => {
                if array.is_null(row) {
                    builder.append_null();
                } else {
                    let mut list = builder.try_new_list()?;
                    let offsets = array.value_offsets();
                    let (Some(&start), Some(&end)) = (offsets.get(row), offsets.get(row + 1))
                    else {
                        return exec_err!("LargeListArray offset {row} out of bounds");
                    };
                    for i in (start as usize)..(end as usize) {
                        values.append_row(i, &mut list)?;
                    }
                    list.finish();
                }
                Ok(())
            }
            Self::FixedSizeList { array, values } => {
                if array.is_null(row) {
                    builder.append_null();
                } else {
                    let mut list = builder.try_new_list()?;
                    let start = array.value_offset_at(row);
                    let end = start + array.value_length() as usize;
                    for i in start..end {
                        values.append_row(i, &mut list)?;
                    }
                    list.finish();
                }
                Ok(())
            }
            Self::ListView { array, values } => {
                if array.is_null(row) {
                    builder.append_null();
                } else {
                    let mut list = builder.try_new_list()?;
                    let (Some(&off), Some(&sz)) =
                        (array.value_offsets().get(row), array.value_sizes().get(row))
                    else {
                        return exec_err!("ListViewArray index {row} out of bounds");
                    };
                    let start = off as usize;
                    let end = start + sz as usize;
                    for i in start..end {
                        values.append_row(i, &mut list)?;
                    }
                    list.finish();
                }
                Ok(())
            }
            Self::LargeListView { array, values } => {
                if array.is_null(row) {
                    builder.append_null();
                } else {
                    let mut list = builder.try_new_list()?;
                    let (Some(&off), Some(&sz)) =
                        (array.value_offsets().get(row), array.value_sizes().get(row))
                    else {
                        return exec_err!("LargeListViewArray index {row} out of bounds");
                    };
                    let start = off as usize;
                    let end = start + sz as usize;
                    for i in start..end {
                        values.append_row(i, &mut list)?;
                    }
                    list.finish();
                }
                Ok(())
            }
        }
    }
}

fn cast_variant_list_to_variant(field: &Field, arr: &ArrayRef) -> Result<StructArray> {
    let source = VariantListSource::try_new(field, arr)?;
    let mut builder = VariantArrayBuilder::new(arr.len());
    for row in 0..arr.len() {
        source.append_row(row, &mut builder)?;
    }
    let struct_array: StructArray = builder.build().into();
    convert_variant_binaryview_to_binary(struct_array)
}

/// Aligns an existing Variant storage `StructArray` (unshredding first if needed) to match
/// `target_type`'s field ordering, binary storage types, child nullability, and field metadata.
pub(crate) fn align_variant_storage_array(
    array: &dyn Array,
    target_type: &DataType,
) -> Result<StructArray> {
    let DataType::Struct(target_fields) = target_type else {
        return exec_err!("expected STRUCT target for VARIANT storage, got {target_type}");
    };
    let unshredded_holder = if is_shredded_variant_storage_type(array.data_type())
        && !is_shredded_variant_storage_type(target_type)
    {
        let variant = VariantArray::try_new(array)?;
        Some(unshred_variant(&variant)?.into_inner())
    } else {
        None
    };
    let src_struct = match &unshredded_holder {
        Some(s) => s,
        None => array.as_struct_opt().ok_or_else(|| {
            exec_datafusion_err!(
                "expected StructArray for VARIANT storage, got {}",
                array.data_type()
            )
        })?,
    };
    let mut children = Vec::with_capacity(target_fields.len());
    let mut outer_nulls = src_struct.nulls().cloned();
    for target_field in target_fields.iter() {
        let src_col = src_struct
            .column_by_name(target_field.name())
            .ok_or_else(|| {
                exec_datafusion_err!(
                    "missing variant storage field '{}' in source type {}",
                    target_field.name(),
                    src_struct.data_type()
                )
            })?;
        let col = if src_col.data_type() == target_field.data_type() {
            Arc::clone(src_col)
        } else {
            arrow::compute::cast(src_col.as_ref(), target_field.data_type())?
        };
        if !target_field.is_nullable() && col.null_count() > 0 {
            outer_nulls = NullBuffer::union(outer_nulls.as_ref(), col.nulls());
        }
        children.push(col);
    }
    Ok(StructArray::try_new_with_length(
        target_fields.clone(),
        children,
        outer_nulls,
        src_struct.len(),
    )?)
}

/// Implements `CAST(expr AS VARIANT)` for Spark-compatible variant conversion.
///
/// Converts any supported Arrow type to a Variant using `parquet-variant-compute`.
/// Map and Struct types are rejected (matching Spark behavior).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct CastToVariant {
    signature: Signature,
}

impl CastToVariant {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }

    pub fn validate_input_type(input_type: &DataType) -> Result<()> {
        match unwrap_dictionary_and_ree(input_type) {
            DataType::Map(_, _) => exec_err!("cannot cast MAP to VARIANT"),
            DataType::Struct(_) => exec_err!("cannot cast STRUCT to VARIANT"),
            _ => Ok(()),
        }
    }
}

impl Default for CastToVariant {
    fn default() -> Self {
        Self::new()
    }
}

impl ScalarUDFImpl for CastToVariant {
    fn name(&self) -> &str {
        "spark_cast_to_variant"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [arg] = args.arg_fields else {
            return exec_err!(
                "{} requires 1 argument, got {}",
                self.name(),
                args.arg_fields.len()
            );
        };
        let data_type = DataType::Struct(Fields::from(vec![
            Field::new(VARIANT_VALUE_FIELD_NAME, DataType::Binary, false),
            variant_metadata_field(DataType::Binary, false),
        ]));
        let leaf_type = unwrap_dictionary_and_ree(arg.data_type());
        let nullable = arg.is_nullable()
            || arg.data_type().is_null()
            || unpacked_values_nullable(arg.data_type())
            || matches!(
                leaf_type,
                DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Utf8View
                    | DataType::Date32
                    | DataType::Date64
            );
        Ok(Arc::new(
            Field::new(self.name(), data_type, nullable).with_extension_type(VariantType),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [arg] = args.args.as_slice() else {
            return exec_err!(
                "{} requires 1 argument, got {}",
                self.name(),
                args.args.len()
            );
        };
        let unwrapped_field = args.arg_fields.first().map(|f| unwrap_encoded_field(f));
        let unwrapped_type = unwrapped_field
            .as_ref()
            .map(|f| f.data_type().clone())
            .unwrap_or_else(|| unwrap_dictionary_and_ree(&arg.data_type()).clone());
        let is_variant_input = unwrapped_field
            .as_ref()
            .is_some_and(is_variant_storage_field)
            || is_marked_variant_storage_type(&unwrapped_type);

        if !is_variant_input {
            Self::validate_input_type(&unwrapped_type)?;
        }

        let target_type = args.return_field.data_type();
        let cast_array = |arr: &ArrayRef| -> Result<StructArray> {
            let unpacked = unpack_array_if_encoded(arr)?;
            if is_variant_input {
                return align_variant_storage_array(unpacked.as_ref(), target_type);
            }
            if let Some(field) = unwrapped_field.as_ref()
                && list_contains_variant(field)
            {
                return cast_variant_list_to_variant(field, &unpacked);
            }
            let variant_array = cast_to_variant(unpacked.as_ref())?;
            let struct_array: StructArray = variant_array.into();
            convert_variant_binaryview_to_binary(struct_array)
        };

        match arg {
            ColumnarValue::Scalar(scalar) => {
                if scalar.is_null() {
                    let fields = Fields::from(vec![
                        Field::new(VARIANT_VALUE_FIELD_NAME, DataType::Binary, false),
                        variant_metadata_field(DataType::Binary, false),
                    ]);
                    let null_struct = StructArray::new_null(fields, 1);
                    return Ok(ColumnarValue::Scalar(ScalarValue::Struct(Arc::new(
                        null_struct,
                    ))));
                }
                let arr = scalar.to_array()?;
                let struct_array = cast_array(&arr)?;
                Ok(ColumnarValue::Scalar(ScalarValue::Struct(Arc::new(
                    struct_array,
                ))))
            }
            ColumnarValue::Array(arr) => {
                if is_variant_input && arr.data_type() == target_type {
                    return Ok(ColumnarValue::Array(Arc::clone(arr)));
                }
                let struct_array = cast_array(arr)?;
                Ok(ColumnarValue::Array(Arc::new(struct_array) as ArrayRef))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow::buffer::{NullBuffer, OffsetBuffer};
    use datafusion::config::ConfigOptions;
    use parquet_variant_json::VariantToJson;

    use super::*;

    fn variant_field(name: &str) -> Arc<Field> {
        let data_type = DataType::Struct(Fields::from(vec![
            Field::new(VARIANT_VALUE_FIELD_NAME, DataType::Binary, false),
            variant_metadata_field(DataType::Binary, false),
        ]));
        Arc::new(Field::new(name, data_type, true).with_extension_type(VariantType))
    }

    fn build_variant_values(
        values: &[Option<parquet_variant::Variant<'_, '_>>],
    ) -> Result<ArrayRef> {
        let mut builder = VariantArrayBuilder::new(values.len());
        for value in values {
            match value {
                Some(v) => builder.append_variant(v.clone()),
                None => builder.append_null(),
            }
        }
        let struct_array: StructArray = builder.build().into();
        Ok(Arc::new(convert_variant_binaryview_to_binary(
            struct_array,
        )?))
    }

    fn variant_to_json_strings(arr: &dyn Array) -> Result<Vec<Option<String>>> {
        let variants = VariantArray::try_new(arr)?;
        (0..variants.len())
            .map(|i| {
                if variants.is_null(i) {
                    Ok(None)
                } else {
                    Ok(Some(variants.value(i).to_json_string()?))
                }
            })
            .collect()
    }

    #[test]
    fn cast_variant_list_preserves_variant_elements() -> Result<()> {
        let values = build_variant_values(&[
            Some(parquet_variant::Variant::from(1_i32)),
            Some(parquet_variant::Variant::from("hi")),
            None,
            Some(parquet_variant::Variant::Null),
        ])?;
        let item_field = variant_field("item");
        let list_array = Arc::new(ListArray::try_new(
            Arc::clone(&item_field),
            OffsetBuffer::new(vec![0_i32, 2, 4, 4, 4].into()),
            values,
            Some(NullBuffer::from(vec![true, true, true, false])),
        )?);
        let list_field = Arc::new(Field::new(
            "arr",
            DataType::List(Arc::clone(&item_field)),
            true,
        ));

        let udf = CastToVariant::new();
        let return_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &[Arc::clone(&list_field)],
            scalar_arguments: &[None],
        })?;
        let result = udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(list_array)],
            arg_fields: vec![list_field],
            number_rows: 4,
            return_field,
            config_options: Arc::new(ConfigOptions::default()),
        })?;
        let ColumnarValue::Array(out) = result else {
            return exec_err!("expected array output");
        };
        assert_eq!(
            variant_to_json_strings(out.as_ref())?,
            vec![
                Some("[1,\"hi\"]".to_string()),
                Some("[null,null]".to_string()),
                Some("[]".to_string()),
                None,
            ]
        );
        Ok(())
    }

    #[test]
    fn cast_nested_variant_list_preserves_nesting() -> Result<()> {
        let values = build_variant_values(&[Some(parquet_variant::Variant::from(1_i32))])?;
        let item_field = variant_field("item");
        let inner_list = Arc::new(ListArray::try_new(
            Arc::clone(&item_field),
            OffsetBuffer::new(vec![0_i32, 1, 1].into()),
            values,
            Some(NullBuffer::from(vec![true, false])),
        )?);
        let inner_field = Arc::new(Field::new("item", DataType::List(item_field), true));
        let outer_list = Arc::new(ListArray::try_new(
            Arc::clone(&inner_field),
            OffsetBuffer::new(vec![0_i32, 2].into()),
            inner_list,
            None,
        )?);
        let outer_field = Arc::new(Field::new("nested", DataType::List(inner_field), true));

        let udf = CastToVariant::new();
        let return_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &[Arc::clone(&outer_field)],
            scalar_arguments: &[None],
        })?;
        let result = udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(outer_list)],
            arg_fields: vec![outer_field],
            number_rows: 1,
            return_field,
            config_options: Arc::new(ConfigOptions::default()),
        })?;
        let ColumnarValue::Array(out) = result else {
            return exec_err!("expected array output");
        };
        assert_eq!(
            variant_to_json_strings(out.as_ref())?,
            vec![Some("[[1],null]".to_string())]
        );
        Ok(())
    }
}
