// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, FixedSizeListArray, LargeListArray, LargeListViewArray, ListArray,
    ListViewArray, StructArray,
};
use arrow::datatypes::{DataType, Field, Fields};
use datafusion::error::Result;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::scalar::ScalarValue;
use datafusion_common::{exec_err, internal_err};
use parquet_variant::VariantBuilderExt;
use parquet_variant_compute::{VariantArray, VariantArrayBuilder, VariantType, cast_to_variant};
use sail_common_datafusion::variant::{
    VARIANT_VALUE_FIELD_NAME, is_variant_storage_field, variant_metadata_field,
};

use super::parse_json::convert_variant_binaryview_to_binary;

fn list_contains_variant(field: &Field) -> bool {
    match field.data_type() {
        DataType::List(elem)
        | DataType::LargeList(elem)
        | DataType::FixedSizeList(elem, _)
        | DataType::ListView(elem)
        | DataType::LargeListView(elem) => {
            is_variant_storage_field(elem) || list_contains_variant(elem)
        }
        _ => false,
    }
}

enum VariantListSource<'a> {
    Variant(VariantArray),
    List {
        array: &'a ListArray,
        values: Box<VariantListSource<'a>>,
    },
    LargeList {
        array: &'a LargeListArray,
        values: Box<VariantListSource<'a>>,
    },
    FixedSizeList {
        array: &'a FixedSizeListArray,
        values: Box<VariantListSource<'a>>,
    },
    ListView {
        array: &'a ListViewArray,
        values: Box<VariantListSource<'a>>,
    },
    LargeListView {
        array: &'a LargeListViewArray,
        values: Box<VariantListSource<'a>>,
    },
}

impl<'a> VariantListSource<'a> {
    fn try_new(field: &Field, arr: &'a dyn Array) -> Result<Self> {
        if is_variant_storage_field(field) {
            return Ok(Self::Variant(VariantArray::try_new(arr)?));
        }
        match field.data_type() {
            DataType::List(elem) => {
                let array = arr.as_list::<i32>();
                let values = Box::new(Self::try_new(elem, array.values().as_ref())?);
                Ok(Self::List { array, values })
            }
            DataType::LargeList(elem) => {
                let array = arr.as_list::<i64>();
                let values = Box::new(Self::try_new(elem, array.values().as_ref())?);
                Ok(Self::LargeList { array, values })
            }
            DataType::FixedSizeList(elem, _) => {
                let array = arr.as_fixed_size_list();
                let values = Box::new(Self::try_new(elem, array.values().as_ref())?);
                Ok(Self::FixedSizeList { array, values })
            }
            DataType::ListView(elem) => {
                let array = arr.as_list_view::<i32>();
                let values = Box::new(Self::try_new(elem, array.values().as_ref())?);
                Ok(Self::ListView { array, values })
            }
            DataType::LargeListView(elem) => {
                let array = arr.as_list_view::<i64>();
                let values = Box::new(Self::try_new(elem, array.values().as_ref())?);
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
                    for i in (offsets[row] as usize)..(offsets[row + 1] as usize) {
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
                    for i in (offsets[row] as usize)..(offsets[row + 1] as usize) {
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
                    let start = array.value_offsets()[row] as usize;
                    let end = start + array.value_sizes()[row] as usize;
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
                    let start = array.value_offsets()[row] as usize;
                    let end = start + array.value_sizes()[row] as usize;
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

fn cast_variant_list_to_variant(field: &Field, arr: &dyn Array) -> Result<StructArray> {
    let source = VariantListSource::try_new(field, arr)?;
    let mut builder = VariantArrayBuilder::new(arr.len());
    for row in 0..arr.len() {
        source.append_row(row, &mut builder)?;
    }
    let struct_array: StructArray = builder.build().into();
    convert_variant_binaryview_to_binary(struct_array)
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
        match input_type {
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
        let nullable = arg.is_nullable()
            || matches!(
                arg.data_type(),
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
        let input_field = args.arg_fields.first().map(Arc::as_ref);
        let input_type = input_field
            .map(|f| f.data_type().clone())
            .unwrap_or(DataType::Null);

        Self::validate_input_type(&input_type)?;

        let cast_array = |arr: &dyn Array| -> Result<StructArray> {
            if let Some(field) = input_field
                && list_contains_variant(field)
            {
                return cast_variant_list_to_variant(field, arr);
            }
            let variant_array = cast_to_variant(arr)?;
            let struct_array: StructArray = variant_array.into();
            convert_variant_binaryview_to_binary(struct_array)
        };

        let arg = &args.args[0];
        match arg {
            ColumnarValue::Scalar(scalar) => {
                if scalar.is_null() {
                    // SQL NULL → NULL Variant struct (must match promised return type)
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
                let struct_array = cast_array(arr.as_ref())?;
                Ok(ColumnarValue::Scalar(ScalarValue::Struct(Arc::new(
                    struct_array,
                ))))
            }
            ColumnarValue::Array(arr) => {
                let struct_array = cast_array(arr.as_ref())?;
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
