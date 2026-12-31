// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::sync::Arc;

use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use datafusion::arrow::array::{
    ArrayRef, AsArray, Int32Array, RecordBatch, StructArray, make_array,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema, TimeUnit};
use sail_common::geoarrow::extension::GeoArrowWkbType;

use super::{SparkGeoKind, SparkGeoMetadata};
use crate::error::{SparkError, SparkResult};

/// Spark Connect uses a different Arrow layout from execution for TIME and spatial values.
/// Keep the original fields for the logical Spark schema sent before the batches.
pub(crate) fn prepare_result_batch(batch: &RecordBatch) -> SparkResult<Cow<'_, RecordBatch>> {
    let schema = batch.schema_ref();
    if !schema.fields().iter().any(needs_conversion) {
        return Ok(Cow::Borrowed(batch));
    }
    let (fields, columns) = convert_fields(schema.fields(), batch.columns())?;
    let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
    Ok(Cow::Owned(RecordBatch::try_new(Arc::new(schema), columns)?))
}

fn needs_conversion(field: &FieldRef) -> bool {
    match field.data_type() {
        DataType::Time32(_) | DataType::Time64(TimeUnit::Microsecond) => true,
        DataType::Struct(fields) => fields.iter().any(needs_conversion),
        DataType::List(child)
        | DataType::LargeList(child)
        | DataType::FixedSizeList(child, _)
        | DataType::Map(child, _) => needs_conversion(child),
        _ => field.extension_type_name() == Some(GeoArrowWkbType::NAME),
    }
}

fn convert_fields(
    fields: &[FieldRef],
    arrays: &[ArrayRef],
) -> SparkResult<(Vec<FieldRef>, Vec<ArrayRef>)> {
    let mut output_fields = Vec::with_capacity(fields.len());
    let mut output_arrays = Vec::with_capacity(fields.len());
    for (field, array) in fields.iter().zip(arrays) {
        let (field, array) = convert_field(field, array)?;
        output_fields.push(field);
        output_arrays.push(array);
    }
    Ok((output_fields, output_arrays))
}

fn convert_field(field: &FieldRef, array: &ArrayRef) -> SparkResult<(FieldRef, ArrayRef)> {
    if !needs_conversion(field) {
        return Ok((field.clone(), array.clone()));
    }
    let mut output = field.as_ref().clone();
    let converted: ArrayRef = match field.data_type() {
        DataType::Time32(unit) | DataType::Time64(unit) => {
            let precision = match unit {
                TimeUnit::Second => "0",
                TimeUnit::Millisecond => "3",
                TimeUnit::Microsecond => "6",
                TimeUnit::Nanosecond => "9",
            };
            output
                .metadata_mut()
                .insert("SPARK::time::precision".to_string(), precision.to_string());
            cast(array, &DataType::Time64(TimeUnit::Nanosecond))?
        }
        DataType::Struct(fields) => {
            let (fields, columns) = convert_fields(fields, array.as_struct().columns())?;
            Arc::new(StructArray::try_new(
                fields.into(),
                columns,
                array.nulls().cloned(),
            )?)
        }
        DataType::List(child)
        | DataType::LargeList(child)
        | DataType::FixedSizeList(child, _)
        | DataType::Map(child, _) => {
            // Only the child changes. Keep the parent's offsets, length and validity.
            let data = array.to_data();
            let [values] = data.child_data() else {
                return Err(SparkError::internal(
                    "expected one child array for list or map",
                ));
            };
            let (child, values) = convert_field(child, &make_array(values.clone()))?;
            let target = match field.data_type() {
                DataType::List(_) => DataType::List(child),
                DataType::LargeList(_) => DataType::LargeList(child),
                DataType::FixedSizeList(_, size) => DataType::FixedSizeList(child, *size),
                DataType::Map(_, sorted) => DataType::Map(child, *sorted),
                _ => return Err(SparkError::internal("expected a list or map")),
            };
            make_array(
                data.into_builder()
                    .data_type(target)
                    .child_data(vec![values.to_data()])
                    .build()?,
            )
        }
        _ => {
            let ext = field.try_extension_type::<GeoArrowWkbType>()?;
            let meta: SparkGeoMetadata = ext.metadata.try_into()?;
            let tag = match meta.kind {
                SparkGeoKind::Geometry => "geometry",
                SparkGeoKind::Geography => "geography",
            };
            output.metadata_mut().remove(EXTENSION_TYPE_NAME_KEY);
            output.metadata_mut().remove(EXTENSION_TYPE_METADATA_KEY);
            let wkb = Field::new("wkb", array.data_type().clone(), false).with_metadata([
                (tag.to_string(), "true".to_string()),
                ("srid".to_string(), meta.srid.to_string()),
            ]);
            // Nulls belong to the struct. PyArrow checks the physical validity of
            // the non-nullable WKB child even when its parent row is null.
            let values = if array.null_count() == 0 {
                array.clone()
            } else {
                make_array(array.to_data().into_builder().nulls(None).build()?)
            };
            Arc::new(StructArray::try_new(
                vec![Field::new("srid", DataType::Int32, false), wkb].into(),
                vec![
                    Arc::new(Int32Array::from_value(meta.srid, array.len())),
                    values,
                ],
                array.nulls().cloned(),
            )?)
        }
    };
    Ok((
        Arc::new(output.with_data_type(converted.data_type().clone())),
        converted,
    ))
}
