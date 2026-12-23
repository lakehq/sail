// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, RecordBatch, StructArray, new_empty_array};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema as ArrowSchema, SchemaRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};

use crate::datasource::type_converter::iceberg_type_to_arrow;
use crate::spec::types::values::{Literal, PrimitiveLiteral};
use crate::spec::types::{ListType, MapType, NestedField, PrimitiveType, StructType, Type};
use crate::spec::{DataContentType, DataFile, DataFileFormat, ManifestEntry, TableMetadata};
use crate::utils::conversions::to_scalar;

#[derive(Clone)]
pub(super) struct ReadableField {
    id: i32,
    name: String,
    primitive: PrimitiveType,
}

pub(super) fn data_file_fields(partition_type: &StructType) -> Result<Vec<Field>> {
    let mut fields = vec![
        Field::new("content", DataType::Int32, true),
        Field::new("file_path", DataType::Utf8, false),
        Field::new("file_format", DataType::Utf8, false),
        Field::new("spec_id", DataType::Int32, true),
    ];
    if !partition_type.fields().is_empty() {
        fields.push(Field::new(
            "partition",
            iceberg_type_to_arrow(&Type::Struct(partition_type.clone()))?,
            false,
        ));
    }
    fields.extend([
        Field::new("record_count", DataType::Int64, false),
        Field::new("file_size_in_bytes", DataType::Int64, false),
        Field::new(
            "column_sizes",
            iceberg_type_to_arrow(&count_map_type())?,
            true,
        ),
        Field::new(
            "value_counts",
            iceberg_type_to_arrow(&count_map_type())?,
            true,
        ),
        Field::new(
            "null_value_counts",
            iceberg_type_to_arrow(&count_map_type())?,
            true,
        ),
        Field::new(
            "nan_value_counts",
            iceberg_type_to_arrow(&count_map_type())?,
            true,
        ),
        Field::new(
            "lower_bounds",
            iceberg_type_to_arrow(&bound_map_type())?,
            true,
        ),
        Field::new(
            "upper_bounds",
            iceberg_type_to_arrow(&bound_map_type())?,
            true,
        ),
        Field::new("key_metadata", DataType::Binary, true),
        Field::new(
            "split_offsets",
            iceberg_type_to_arrow(&i64_list_type())?,
            true,
        ),
        Field::new(
            "equality_ids",
            iceberg_type_to_arrow(&i32_list_type())?,
            true,
        ),
        Field::new("sort_order_id", DataType::Int32, true),
        Field::new("first_row_id", DataType::Int64, true),
        Field::new("referenced_data_file", DataType::Utf8, true),
        Field::new("content_offset", DataType::Int64, true),
        Field::new("content_size_in_bytes", DataType::Int64, true),
    ]);
    Ok(fields)
}

pub(super) fn data_file_struct_array(
    metadata: &TableMetadata,
    entries: &[ManifestEntry],
    partition_type: &StructType,
    fields: &Fields,
) -> Result<ArrayRef> {
    if entries.is_empty() {
        let arrays = fields
            .iter()
            .map(|field| new_empty_array(field.data_type()))
            .collect();
        return Ok(Arc::new(StructArray::try_new(
            fields.clone(),
            arrays,
            None,
        )?));
    }
    let mut columns = vec![Vec::with_capacity(entries.len()); fields.len()];
    for entry in entries {
        for (column, field) in columns.iter_mut().zip(fields.iter()) {
            column.push(file_value(
                metadata,
                entry,
                partition_type,
                &[],
                field.name(),
            )?);
        }
    }
    let arrays = columns
        .into_iter()
        .map(ScalarValue::iter_to_array)
        .collect::<Result<Vec<ArrayRef>>>()?;
    Ok(Arc::new(StructArray::try_new(
        fields.clone(),
        arrays,
        None,
    )?))
}

pub(crate) fn schema(metadata: &TableMetadata) -> Result<SchemaRef> {
    let partition_type = unified_partition_type(metadata, false)?;
    let readable_fields = readable_fields(metadata)?;
    let mut fields = data_file_fields(&partition_type)?;
    fields.push(Field::new(
        "readable_metrics",
        readable_metrics_type(&readable_fields)?,
        true,
    ));
    Ok(Arc::new(ArrowSchema::new(fields)))
}

pub(crate) struct FilesProjection<'a> {
    metadata: &'a TableMetadata,
    schema: SchemaRef,
    partition_type: StructType,
    readable_fields: Vec<ReadableField>,
}

impl<'a> FilesProjection<'a> {
    pub(crate) fn try_new(metadata: &'a TableMetadata, projection: &[usize]) -> Result<Self> {
        let schema = Arc::new(schema(metadata)?.project(projection)?);
        let partition_type = unified_partition_type(metadata, false)?;
        let readable_fields = if schema
            .fields()
            .iter()
            .any(|field| field.name() == "readable_metrics")
        {
            readable_fields(metadata)?
        } else {
            vec![]
        };
        Ok(Self {
            metadata,
            schema,
            partition_type,
            readable_fields,
        })
    }

    pub(crate) fn batch(&self, entries: &[ManifestEntry]) -> Result<RecordBatch> {
        if entries.is_empty() {
            let columns = self
                .schema
                .fields()
                .iter()
                .map(|field| new_empty_array(field.data_type()))
                .collect();
            return RecordBatch::try_new(self.schema.clone(), columns).map_err(Into::into);
        }
        let mut columns = vec![Vec::with_capacity(entries.len()); self.schema.fields().len()];
        for entry in entries {
            for (column, field) in columns.iter_mut().zip(self.schema.fields()) {
                column.push(file_value(
                    self.metadata,
                    entry,
                    &self.partition_type,
                    &self.readable_fields,
                    field.name(),
                )?);
            }
        }
        let columns = columns
            .into_iter()
            .map(ScalarValue::iter_to_array)
            .collect::<Result<Vec<ArrayRef>>>()?;
        RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &datafusion::arrow::array::RecordBatchOptions::new()
                .with_row_count(Some(entries.len())),
        )
        .map_err(Into::into)
    }
}

fn file_value(
    metadata: &TableMetadata,
    entry: &ManifestEntry,
    partition_type: &StructType,
    readable_fields: &[ReadableField],
    name: &str,
) -> Result<ScalarValue> {
    let file = &entry.data_file;
    let encoding = &entry.metric_encoding;
    Ok(match name {
        "content" => ScalarValue::Int32(Some(match file.content {
            DataContentType::Data => 0,
            DataContentType::PositionDeletes => 1,
            DataContentType::EqualityDeletes => 2,
        })),
        "file_path" => ScalarValue::Utf8(Some(file.file_path.clone())),
        "file_format" => ScalarValue::Utf8(Some(file_format_name(file.file_format).to_string())),
        "spec_id" => ScalarValue::Int32(Some(file.partition_spec_id)),
        "partition" => partition_value(metadata, file, partition_type)?,
        "record_count" => ScalarValue::Int64(Some(u64_to_i64(file.record_count, name)?)),
        "file_size_in_bytes" => {
            ScalarValue::Int64(Some(u64_to_i64(file.file_size_in_bytes, name)?))
        }
        "column_sizes" => count_map_scalar(&file.column_sizes, encoding.empty_column_sizes)?,
        "value_counts" => count_map_scalar(&file.value_counts, encoding.empty_value_counts)?,
        "null_value_counts" => {
            count_map_scalar(&file.null_value_counts, encoding.empty_null_value_counts)?
        }
        "nan_value_counts" => {
            count_map_scalar(&file.nan_value_counts, encoding.empty_nan_value_counts)?
        }
        "lower_bounds" => bound_map_scalar(&file.lower_bounds, encoding.lower_bounds.as_deref())?,
        "upper_bounds" => bound_map_scalar(&file.upper_bounds, encoding.upper_bounds.as_deref())?,
        "key_metadata" => ScalarValue::Binary(file.key_metadata.clone()),
        "split_offsets" => i64_list_scalar(&file.split_offsets)?,
        "equality_ids" => i32_list_scalar(&file.equality_ids)?,
        "sort_order_id" => ScalarValue::Int32(file.sort_order_id),
        "first_row_id" => ScalarValue::Int64(file.first_row_id),
        "referenced_data_file" => ScalarValue::Utf8(file.referenced_data_file.clone()),
        "content_offset" => ScalarValue::Int64(file.content_offset),
        "content_size_in_bytes" => ScalarValue::Int64(file.content_size_in_bytes),
        "readable_metrics" => readable_metrics_scalar(file, readable_fields)?,
        _ => {
            return Err(DataFusionError::Internal(format!(
                "Unknown Iceberg file metadata column: {name}"
            )));
        }
    })
}

fn count_map_type() -> Type {
    Type::Map(MapType::new(
        Arc::new(NestedField::map_key_element(
            1,
            Type::Primitive(PrimitiveType::Int),
        )),
        Arc::new(NestedField::map_value_element(
            2,
            Type::Primitive(PrimitiveType::Long),
            true,
        )),
    ))
}

fn bound_map_type() -> Type {
    Type::Map(MapType::new(
        Arc::new(NestedField::map_key_element(
            1,
            Type::Primitive(PrimitiveType::Int),
        )),
        Arc::new(NestedField::map_value_element(
            2,
            Type::Primitive(PrimitiveType::Binary),
            true,
        )),
    ))
}

fn count_map_scalar(
    values: &std::collections::HashMap<i32, u64>,
    explicitly_empty: bool,
) -> Result<ScalarValue> {
    let map_type = count_map_type();
    if values.is_empty() && !explicitly_empty {
        return null_scalar(&iceberg_type_to_arrow(&map_type)?);
    }
    let mut entries = values.iter().collect::<Vec<_>>();
    entries.sort_by_key(|(key, _)| **key);
    let literal = Literal::Map(
        entries
            .into_iter()
            .map(|(key, value)| {
                Ok((
                    Literal::Primitive(PrimitiveLiteral::Int(*key)),
                    Some(Literal::Primitive(PrimitiveLiteral::Long(u64_to_i64(
                        *value,
                        "file metric",
                    )?))),
                ))
            })
            .collect::<Result<Vec<_>>>()?,
    );
    to_scalar(&literal, &map_type)
}

fn bound_map_scalar(
    values: &std::collections::HashMap<i32, crate::spec::Datum>,
    encoded: Option<&[(i32, Vec<u8>)]>,
) -> Result<ScalarValue> {
    let map_type = bound_map_type();
    let mut entries = match encoded {
        Some(entries) => entries.to_vec(),
        None if values.is_empty() => return null_scalar(&iceberg_type_to_arrow(&map_type)?),
        None => values
            .iter()
            .map(|(key, datum)| Ok((*key, datum.to_bytes().map_err(DataFusionError::Plan)?)))
            .collect::<Result<Vec<_>>>()?,
    };
    entries.sort_by_key(|(key, _)| *key);
    let literal = Literal::Map(
        entries
            .into_iter()
            .map(|(key, bytes)| {
                (
                    Literal::Primitive(PrimitiveLiteral::Int(key)),
                    Some(Literal::Primitive(PrimitiveLiteral::Binary(bytes))),
                )
            })
            .collect(),
    );
    to_scalar(&literal, &map_type)
}

fn i64_list_type() -> Type {
    Type::List(ListType::new(Arc::new(NestedField::list_element(
        1,
        Type::Primitive(PrimitiveType::Long),
        true,
    ))))
}

fn i32_list_type() -> Type {
    Type::List(ListType::new(Arc::new(NestedField::list_element(
        1,
        Type::Primitive(PrimitiveType::Int),
        true,
    ))))
}

fn i64_list_scalar(values: &[i64]) -> Result<ScalarValue> {
    let list_type = i64_list_type();
    if values.is_empty() {
        return null_scalar(&iceberg_type_to_arrow(&list_type)?);
    }
    to_scalar(
        &Literal::List(
            values
                .iter()
                .map(|value| Some(Literal::Primitive(PrimitiveLiteral::Long(*value))))
                .collect(),
        ),
        &list_type,
    )
}

fn i32_list_scalar(values: &[i32]) -> Result<ScalarValue> {
    let list_type = i32_list_type();
    if values.is_empty() {
        return null_scalar(&iceberg_type_to_arrow(&list_type)?);
    }
    to_scalar(
        &Literal::List(
            values
                .iter()
                .map(|value| Some(Literal::Primitive(PrimitiveLiteral::Int(*value))))
                .collect(),
        ),
        &list_type,
    )
}

pub(crate) fn partition_value(
    metadata: &TableMetadata,
    file: &DataFile,
    partition_type: &StructType,
) -> Result<ScalarValue> {
    projected_partition(metadata, file, partition_type).map(|(_, value)| value)
}

pub(super) fn projected_partition(
    metadata: &TableMetadata,
    file: &DataFile,
    partition_type: &StructType,
) -> Result<(usize, ScalarValue)> {
    let spec = metadata
        .partition_specs
        .iter()
        .find(|spec| spec.spec_id() == file.partition_spec_id)
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Unknown Iceberg partition spec {} for file '{}'",
                file.partition_spec_id, file.file_path
            ))
        })?;
    let mut projected_fields = 0;
    let values = partition_type
        .fields()
        .iter()
        .map(|field| {
            let value = spec
                .fields()
                .iter()
                .position(|partition_field| partition_field.field_id == field.id)
                .inspect(|_| projected_fields += 1)
                .and_then(|index| file.partition.get(index))
                .cloned()
                .flatten();
            (field.name.clone(), value)
        })
        .collect();
    let value = to_scalar(
        &Literal::Struct(values),
        &Type::Struct(partition_type.clone()),
    )?;
    Ok((projected_fields, value))
}

pub(super) fn readable_metrics_type(fields: &[ReadableField]) -> Result<DataType> {
    iceberg_type_to_arrow(&readable_metrics_iceberg_type(fields))
}

pub(super) fn readable_metrics_scalar(
    file: &DataFile,
    fields: &[ReadableField],
) -> Result<ScalarValue> {
    if fields.is_empty() {
        return Ok(ScalarValue::Struct(Arc::new(
            StructArray::new_empty_fields(1, None),
        )));
    }
    let mut metric_fields = Vec::with_capacity(fields.len());
    let mut metric_values = Vec::with_capacity(fields.len());
    for field in fields {
        let metric_type = readable_metric_iceberg_type(&field.primitive);
        metric_fields.push(Arc::new(NestedField::optional(
            field.id,
            &field.name,
            metric_type.clone(),
        )));
        let count = |values: &std::collections::HashMap<i32, u64>| {
            values
                .get(&field.id)
                .map(|value| {
                    u64_to_i64(*value, "readable metric")
                        .map(|value| Literal::Primitive(PrimitiveLiteral::Long(value)))
                })
                .transpose()
        };
        let bound = |values: &std::collections::HashMap<i32, crate::spec::Datum>| {
            values
                .get(&field.id)
                .map(|datum| Literal::Primitive(datum.literal.clone()))
        };
        metric_values.push((
            field.name.clone(),
            Some(Literal::Struct(vec![
                ("column_size".to_string(), count(&file.column_sizes)?),
                ("value_count".to_string(), count(&file.value_counts)?),
                (
                    "null_value_count".to_string(),
                    count(&file.null_value_counts)?,
                ),
                (
                    "nan_value_count".to_string(),
                    count(&file.nan_value_counts)?,
                ),
                ("lower_bound".to_string(), bound(&file.lower_bounds)),
                ("upper_bound".to_string(), bound(&file.upper_bounds)),
            ])),
        ));
    }
    to_scalar(
        &Literal::Struct(metric_values),
        &Type::Struct(StructType::new(metric_fields)),
    )
}

fn readable_metrics_iceberg_type(fields: &[ReadableField]) -> Type {
    Type::Struct(StructType::new(
        fields
            .iter()
            .map(|field| {
                Arc::new(NestedField::optional(
                    field.id,
                    &field.name,
                    readable_metric_iceberg_type(&field.primitive),
                ))
            })
            .collect(),
    ))
}

fn readable_metric_iceberg_type(primitive: &PrimitiveType) -> Type {
    Type::Struct(StructType::new(vec![
        Arc::new(NestedField::optional(
            1,
            "column_size",
            Type::Primitive(PrimitiveType::Long),
        )),
        Arc::new(NestedField::optional(
            2,
            "value_count",
            Type::Primitive(PrimitiveType::Long),
        )),
        Arc::new(NestedField::optional(
            3,
            "null_value_count",
            Type::Primitive(PrimitiveType::Long),
        )),
        Arc::new(NestedField::optional(
            4,
            "nan_value_count",
            Type::Primitive(PrimitiveType::Long),
        )),
        Arc::new(NestedField::optional(
            5,
            "lower_bound",
            Type::Primitive(primitive.clone()),
        )),
        Arc::new(NestedField::optional(
            6,
            "upper_bound",
            Type::Primitive(primitive.clone()),
        )),
    ]))
}

pub(super) fn readable_fields(metadata: &TableMetadata) -> Result<Vec<ReadableField>> {
    let schema = metadata.current_schema().ok_or_else(|| {
        DataFusionError::Plan("Iceberg table metadata is missing the current schema".to_string())
    })?;
    // Metrics use Iceberg's full field paths, including every element, key and
    // value component. A lookup by the short column name can skip list levels.
    fn collect(field: &NestedField, name: String, fields: &mut Vec<ReadableField>) {
        match field.field_type.as_ref() {
            // Iceberg treats variant as a separate type, outside the primitive
            // columns that contribute to readable_metrics.
            Type::Primitive(PrimitiveType::Variant) => {}
            Type::Primitive(primitive) => fields.push(ReadableField {
                id: field.id,
                name,
                primitive: primitive.clone(),
            }),
            Type::Struct(children) => {
                for child in children.fields() {
                    collect(child, format!("{name}.{}", child.name), fields);
                }
            }
            Type::List(list) => collect(&list.element_field, format!("{name}.element"), fields),
            Type::Map(map) => {
                collect(&map.key_field, format!("{name}.key"), fields);
                collect(&map.value_field, format!("{name}.value"), fields);
            }
        }
    }

    let mut fields = Vec::new();
    for field in schema.fields() {
        collect(field, field.name.clone(), &mut fields);
    }
    fields.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(fields)
}

pub(crate) fn unified_partition_type(
    metadata: &TableMetadata,
    include_historical_sources: bool,
) -> Result<StructType> {
    let schema = metadata.current_schema().ok_or_else(|| {
        DataFusionError::Plan("Iceberg table metadata is missing the current schema".to_string())
    })?;
    unified_partition_type_from_parts(
        schema,
        &metadata.schemas,
        &metadata.partition_specs,
        include_historical_sources,
    )
}

pub(crate) fn unified_partition_type_from_parts(
    schema: &crate::spec::Schema,
    schemas: &[crate::spec::Schema],
    partition_specs: &[crate::spec::PartitionSpec],
    include_historical_sources: bool,
) -> Result<StructType> {
    let mut fields: BTreeMap<i32, (Arc<NestedField>, bool)> = BTreeMap::new();
    let mut specs = partition_specs.iter().collect::<Vec<_>>();
    specs.sort_by_key(|spec| std::cmp::Reverse(spec.spec_id()));
    for spec in specs {
        for partition_field in spec.fields() {
            let is_void = matches!(partition_field.transform, crate::spec::Transform::Void);
            // v1 replaces a dropped transform with void: keep the latest name,
            // but recover the result type from the last non-void transform.
            let previous = fields.get(&partition_field.field_id);
            if previous.is_some_and(|(_, was_void)| !was_void || is_void) {
                continue;
            }
            let Ok(source_id) = partition_field.source_id() else {
                continue;
            };
            let source = schema.field_by_id(source_id).or_else(|| {
                if !include_historical_sources {
                    return None;
                }
                schemas
                    .iter()
                    .filter_map(|s| Some((s.schema_id(), s.field_by_id(source_id)?)))
                    .max_by_key(|(id, _)| *id)
                    .map(|(_, field)| field)
            });
            let Some(source) = source else {
                continue;
            };
            let field_type = if matches!(partition_field.transform, crate::spec::Transform::Day) {
                Type::Primitive(PrimitiveType::Date)
            } else {
                partition_field
                    .transform
                    .result_type(source.field_type.as_ref())
                    .map_err(DataFusionError::Plan)?
            };
            fields.insert(
                partition_field.field_id,
                (
                    Arc::new(NestedField::optional(
                        partition_field.field_id,
                        previous.map_or(partition_field.name.as_str(), |(field, _)| {
                            field.name.as_str()
                        }),
                        field_type,
                    )),
                    is_void,
                ),
            );
        }
    }
    Ok(StructType::new(
        fields.into_values().map(|(field, _)| field).collect(),
    ))
}

fn null_scalar(data_type: &DataType) -> Result<ScalarValue> {
    ScalarValue::try_new_null(data_type)
}

pub(super) fn u64_to_i64(value: u64, field: &str) -> Result<i64> {
    i64::try_from(value).map_err(|error| {
        DataFusionError::Plan(format!("Iceberg {field} value does not fit int64: {error}"))
    })
}

fn file_format_name(format: DataFileFormat) -> &'static str {
    match format {
        DataFileFormat::Avro => "AVRO",
        DataFileFormat::Orc => "ORC",
        DataFileFormat::Parquet => "PARQUET",
        DataFileFormat::Puffin => "PUFFIN",
    }
}
