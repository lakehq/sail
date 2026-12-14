// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::builder::{
    ArrayBuilder, BooleanBuilder, ListBuilder, StringBuilder, StructBuilder,
};
use datafusion::arrow::array::{
    ArrayRef, BinaryArray, Int32Array, Int64Array, RecordBatch, RecordBatchOptions, StringArray,
    new_empty_array,
};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema as ArrowSchema, SchemaRef};
use datafusion::common::{DataFusionError, Result};
use sail_common_datafusion::display::{spark_f32_to_string, spark_f64_to_string};

use crate::spec::types::values::{Literal, PrimitiveLiteral};
use crate::spec::{
    FieldSummary, ManifestContentType, ManifestFile, PartitionSpec, PrimitiveType, StructType,
    TableMetadata, Type,
};
use crate::table::Table;
use crate::table::files::{ManifestScope, SnapshotScope, scan_manifests};

fn manifest_fields(all_snapshots: bool) -> Vec<Field> {
    vec![
        Field::new("content", DataType::Int32, false),
        Field::new("path", DataType::Utf8, false),
        Field::new("length", DataType::Int64, false),
        Field::new("partition_spec_id", DataType::Int32, all_snapshots),
        Field::new("added_snapshot_id", DataType::Int64, all_snapshots),
        Field::new("added_data_files_count", DataType::Int32, all_snapshots),
        Field::new("existing_data_files_count", DataType::Int32, all_snapshots),
        Field::new("deleted_data_files_count", DataType::Int32, all_snapshots),
        Field::new("added_delete_files_count", DataType::Int32, false),
        Field::new("existing_delete_files_count", DataType::Int32, false),
        Field::new("deleted_delete_files_count", DataType::Int32, false),
        Field::new(
            "partition_summaries",
            DataType::List(Arc::new(Field::new(
                "element",
                DataType::Struct(partition_summary_fields()),
                false,
            ))),
            all_snapshots,
        ),
    ]
}

pub(super) fn schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(manifest_fields(false)))
}

pub(super) fn all_manifests_schema() -> Arc<ArrowSchema> {
    let mut fields = manifest_fields(true);
    fields.push(Field::new("reference_snapshot_id", DataType::Int64, false));
    fields.push(Field::new("key_metadata", DataType::Binary, true));
    Arc::new(ArrowSchema::new(fields))
}

pub(super) async fn batch(table: &Table, snapshots: SnapshotScope) -> Result<RecordBatch> {
    let metadata = table.metadata();
    let manifests = scan_manifests(
        table.store_context(),
        metadata,
        &ManifestScope {
            snapshots,
            content: None,
        },
    )
    .await?;
    batch_from_manifest_files(metadata, &manifests)
}

pub(crate) struct AllManifestsProjection<'a> {
    metadata: &'a TableMetadata,
    schema: SchemaRef,
}

impl<'a> AllManifestsProjection<'a> {
    pub(crate) fn try_new(metadata: &'a TableMetadata, projection: &[usize]) -> Result<Self> {
        let projected_schema = Arc::new(all_manifests_schema().project(projection)?);
        Ok(Self {
            metadata,
            schema: projected_schema,
        })
    }

    pub(crate) fn batch(&self, pairs: &[(i64, ManifestFile)]) -> Result<RecordBatch> {
        if pairs.is_empty() {
            let columns = self
                .schema
                .fields()
                .iter()
                .map(|field| new_empty_array(field.data_type()))
                .collect();
            return RecordBatch::try_new(self.schema.clone(), columns).map_err(Into::into);
        }

        let mut columns = Vec::with_capacity(self.schema.fields().len());
        for field in self.schema.fields() {
            let array: ArrayRef = match field.name().as_str() {
                "content" => Arc::new(Int32Array::from_iter_values(pairs.iter().map(
                    |(_, manifest)| match &manifest.content {
                        ManifestContentType::Data => 0,
                        ManifestContentType::Deletes => 1,
                    },
                ))),
                "path" => Arc::new(StringArray::from_iter_values(
                    pairs
                        .iter()
                        .map(|(_, manifest)| manifest.manifest_path.as_str()),
                )),
                "length" => Arc::new(Int64Array::from_iter_values(
                    pairs.iter().map(|(_, manifest)| manifest.manifest_length),
                )),
                "partition_spec_id" => Arc::new(Int32Array::from_iter_values(
                    pairs.iter().map(|(_, manifest)| manifest.partition_spec_id),
                )),
                "added_snapshot_id" => Arc::new(Int64Array::from_iter_values(
                    pairs.iter().map(|(_, manifest)| manifest.added_snapshot_id),
                )),
                "added_data_files_count" => {
                    Arc::new(Int32Array::from_iter(pairs.iter().map(|(_, manifest)| {
                        data_count(manifest, manifest.added_files_count, true)
                    })))
                }
                "existing_data_files_count" => {
                    Arc::new(Int32Array::from_iter(pairs.iter().map(|(_, manifest)| {
                        data_count(manifest, manifest.existing_files_count, true)
                    })))
                }
                "deleted_data_files_count" => {
                    Arc::new(Int32Array::from_iter(pairs.iter().map(|(_, manifest)| {
                        data_count(manifest, manifest.deleted_files_count, true)
                    })))
                }
                "added_delete_files_count" => {
                    Arc::new(Int32Array::from_iter_values(pairs.iter().map(
                        |(_, manifest)| delete_count(manifest, manifest.added_files_count),
                    )))
                }
                "existing_delete_files_count" => {
                    Arc::new(Int32Array::from_iter_values(pairs.iter().map(
                        |(_, manifest)| delete_count(manifest, manifest.existing_files_count),
                    )))
                }
                "deleted_delete_files_count" => {
                    Arc::new(Int32Array::from_iter_values(pairs.iter().map(
                        |(_, manifest)| delete_count(manifest, manifest.deleted_files_count),
                    )))
                }
                "partition_summaries" => {
                    let manifests = pairs
                        .iter()
                        .map(|(_, manifest)| manifest)
                        .collect::<Vec<_>>();
                    partition_summaries_array(self.metadata, &manifests, true)?
                }
                "reference_snapshot_id" => Arc::new(Int64Array::from_iter_values(
                    pairs.iter().map(|(snapshot_id, _)| *snapshot_id),
                )),
                "key_metadata" => Arc::new(BinaryArray::from_iter(
                    pairs
                        .iter()
                        .map(|(_, manifest)| manifest.key_metadata.as_deref()),
                )),
                other => {
                    return Err(DataFusionError::Internal(format!(
                        "Unknown Iceberg all_manifests metadata column: {other}"
                    )));
                }
            };
            columns.push(array);
        }
        RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(pairs.len())),
        )
        .map_err(Into::into)
    }
}

#[cfg(test)]
pub(super) fn batch_from_snapshot_manifest_files(
    metadata: &TableMetadata,
    pairs: &[(i64, ManifestFile)],
) -> Result<RecordBatch> {
    let projection = (0..all_manifests_schema().fields().len()).collect::<Vec<_>>();
    AllManifestsProjection::try_new(metadata, &projection)?.batch(pairs)
}

pub(super) fn batch_from_manifest_files(
    metadata: &TableMetadata,
    manifests: &[ManifestFile],
) -> Result<RecordBatch> {
    let manifests = manifests.iter().collect::<Vec<_>>();
    let columns = manifest_columns(metadata, &manifests, false)?;
    RecordBatch::try_new(schema(), columns).map_err(Into::into)
}

fn manifest_columns(
    metadata: &TableMetadata,
    manifests: &[&ManifestFile],
    all_snapshots: bool,
) -> Result<Vec<ArrayRef>> {
    let content = manifests
        .iter()
        .map(|manifest| match &manifest.content {
            ManifestContentType::Data => 0,
            ManifestContentType::Deletes => 1,
        })
        .collect::<Vec<_>>();
    let paths = manifests
        .iter()
        .map(|manifest| manifest.manifest_path.as_str())
        .collect::<Vec<_>>();
    let lengths = manifests
        .iter()
        .map(|manifest| manifest.manifest_length)
        .collect::<Vec<_>>();
    let spec_ids = manifests
        .iter()
        .map(|manifest| manifest.partition_spec_id)
        .collect::<Vec<_>>();
    let snapshot_ids = manifests
        .iter()
        .map(|manifest| manifest.added_snapshot_id)
        .collect::<Vec<_>>();

    let added_data = manifests
        .iter()
        .map(|manifest| data_count(manifest, manifest.added_files_count, all_snapshots))
        .collect::<Vec<_>>();
    let existing_data = manifests
        .iter()
        .map(|manifest| data_count(manifest, manifest.existing_files_count, all_snapshots))
        .collect::<Vec<_>>();
    let deleted_data = manifests
        .iter()
        .map(|manifest| data_count(manifest, manifest.deleted_files_count, all_snapshots))
        .collect::<Vec<_>>();
    let added_deletes = manifests
        .iter()
        .map(|manifest| delete_count(manifest, manifest.added_files_count))
        .collect::<Vec<_>>();
    let existing_deletes = manifests
        .iter()
        .map(|manifest| delete_count(manifest, manifest.existing_files_count))
        .collect::<Vec<_>>();
    let deleted_deletes = manifests
        .iter()
        .map(|manifest| delete_count(manifest, manifest.deleted_files_count))
        .collect::<Vec<_>>();

    let summaries = partition_summaries_array(metadata, manifests, all_snapshots)?;

    Ok(vec![
        Arc::new(Int32Array::from(content)),
        Arc::new(StringArray::from(paths)),
        Arc::new(Int64Array::from(lengths)),
        Arc::new(Int32Array::from(spec_ids)),
        Arc::new(Int64Array::from(snapshot_ids)),
        Arc::new(Int32Array::from(added_data)),
        Arc::new(Int32Array::from(existing_data)),
        Arc::new(Int32Array::from(deleted_data)),
        Arc::new(Int32Array::from(added_deletes)),
        Arc::new(Int32Array::from(existing_deletes)),
        Arc::new(Int32Array::from(deleted_deletes)),
        summaries,
    ])
}

fn data_count(manifest: &ManifestFile, count: Option<i32>, all_snapshots: bool) -> Option<i32> {
    match &manifest.content {
        ManifestContentType::Data if all_snapshots => count,
        ManifestContentType::Data => Some(count.unwrap_or(0)),
        ManifestContentType::Deletes => Some(0),
    }
}

fn delete_count(manifest: &ManifestFile, count: Option<i32>) -> i32 {
    match &manifest.content {
        ManifestContentType::Data => 0,
        ManifestContentType::Deletes => count.unwrap_or(0),
    }
}

fn partition_summaries_array(
    metadata: &TableMetadata,
    manifests: &[&ManifestFile],
    all_snapshots: bool,
) -> Result<ArrayRef> {
    let summary_fields = partition_summary_fields();
    let mut summaries = ListBuilder::new(StructBuilder::from_fields(
        summary_fields.clone(),
        manifests
            .iter()
            .filter_map(|manifest| manifest.partitions.as_ref())
            .map(Vec::len)
            .sum(),
    ))
    .with_field(Field::new(
        "element",
        DataType::Struct(summary_fields),
        false,
    ));
    for manifest in manifests {
        if all_snapshots && manifest.partitions.is_none() {
            summaries.append(false);
        } else {
            append_partition_summaries(&mut summaries, metadata, manifest, all_snapshots)?;
        }
    }
    Ok(Arc::new(summaries.finish()))
}

fn partition_summary_fields() -> Fields {
    vec![
        Arc::new(Field::new("contains_null", DataType::Boolean, false)),
        Arc::new(Field::new("contains_nan", DataType::Boolean, true)),
        Arc::new(Field::new("lower_bound", DataType::Utf8, true)),
        Arc::new(Field::new("upper_bound", DataType::Utf8, true)),
    ]
    .into()
}

fn append_partition_summaries(
    builder: &mut ListBuilder<StructBuilder>,
    metadata: &TableMetadata,
    manifest: &ManifestFile,
    all_snapshots: bool,
) -> Result<()> {
    let (spec, partition_type) =
        manifest_partition_type(metadata, manifest.partition_spec_id, all_snapshots)?;
    let Some(summaries) = manifest.partitions.as_deref() else {
        if spec.fields().is_empty() {
            builder.append(true);
            return Ok(());
        }
        return Err(DataFusionError::Plan(format!(
            "Iceberg manifest '{}' is missing partition summaries for partition spec {}",
            manifest.manifest_path, manifest.partition_spec_id
        )));
    };
    if summaries.len() != spec.fields().len() {
        return Err(DataFusionError::Plan(format!(
            "Iceberg manifest '{}' has {} partition summaries for a spec with {} fields",
            manifest.manifest_path,
            summaries.len(),
            spec.fields().len()
        )));
    }
    for (index, summary) in summaries.iter().enumerate() {
        let field = partition_type.fields().get(index).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Iceberg partition spec {} is missing field {index}",
                manifest.partition_spec_id
            ))
        })?;
        let transform = spec.fields()[index].transform;
        let lower = human_bound(
            transform,
            field.field_type.as_ref(),
            summary.lower_bound_bytes.as_deref(),
        )?;
        let upper = human_bound(
            transform,
            field.field_type.as_ref(),
            summary.upper_bound_bytes.as_deref(),
        )?;
        append_partition_summary(builder.values(), summary, &lower, &upper)?;
    }
    builder.append(true);
    Ok(())
}

fn manifest_partition_type(
    metadata: &TableMetadata,
    spec_id: i32,
    all_snapshots: bool,
) -> Result<(&PartitionSpec, StructType)> {
    let spec = metadata
        .partition_specs
        .iter()
        .find(|spec| spec.spec_id() == spec_id)
        .ok_or_else(|| {
            DataFusionError::Plan(format!("Unknown Iceberg partition spec {spec_id}"))
        })?;
    let partition_type = metadata
        .current_schema()
        .into_iter()
        .chain(metadata.schemas.iter())
        .find(|schema| {
            // all_manifests binds each historical spec against the current schema.
            all_snapshots
                || spec.fields().iter().all(|field| {
                    field.transform == crate::spec::Transform::Void
                        || field
                            .source_id()
                            .is_ok_and(|id| schema.field_by_id(id).is_some())
                })
        })
        .or_else(|| metadata.current_schema())
        .and_then(|schema| spec.partition_type(schema).ok())
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Cannot bind Iceberg partition spec {spec_id} to a retained table schema"
            ))
        })?;
    Ok((spec, partition_type))
}

fn human_bound(
    transform: crate::spec::Transform,
    field_type: &Type,
    bytes: Option<&[u8]>,
) -> Result<String> {
    let Type::Primitive(primitive) = field_type else {
        return Err(DataFusionError::Plan(
            "Iceberg manifest partition bound has a non-primitive type".to_string(),
        ));
    };
    if *primitive == PrimitiveType::Unknown {
        return Ok("null".to_owned());
    }
    let literal = bytes
        .map(|bytes| primitive.literal_from_bytes(bytes).map(Literal::Primitive))
        .transpose()
        .map_err(DataFusionError::Plan)?;
    Ok(match literal.as_ref() {
        Some(Literal::Primitive(PrimitiveLiteral::Float(value))) => spark_f32_to_string(value.0),
        Some(Literal::Primitive(PrimitiveLiteral::Double(value))) => spark_f64_to_string(value.0),
        Some(Literal::Primitive(PrimitiveLiteral::Long(value)))
            if matches!(
                primitive,
                PrimitiveType::Timestamp
                    | PrimitiveType::Timestamptz
                    | PrimitiveType::TimestampNs
                    | PrimitiveType::TimestamptzNs
            ) =>
        {
            timestamp_bound(*value, primitive)
        }
        other => transform.to_human_string(field_type, other),
    })
}

// Iceberg renders timestamp bounds with ISO_LOCAL_DATE_TIME, including
// seconds even on a minute boundary and only significant fractional digits.
fn timestamp_bound(value: i64, primitive: &PrimitiveType) -> String {
    let timestamp = match primitive {
        PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs => {
            chrono::DateTime::from_timestamp_nanos(value)
        }
        _ => {
            let Some(timestamp) = chrono::DateTime::from_timestamp_micros(value) else {
                return value.to_string();
            };
            timestamp
        }
    };
    let mut output = timestamp.format("%FT%T").to_string();
    let nanos = timestamp.timestamp_subsec_nanos();
    if nanos != 0 {
        output.push_str(format!(".{nanos:09}").trim_end_matches('0'));
    }
    if matches!(
        primitive,
        PrimitiveType::Timestamptz | PrimitiveType::TimestamptzNs
    ) {
        output.push_str("+00:00");
    }
    output
}

fn append_partition_summary(
    builder: &mut StructBuilder,
    summary: &FieldSummary,
    lower: &str,
    upper: &str,
) -> Result<()> {
    field_builder::<BooleanBuilder>(builder, 0)?.append_value(summary.contains_null);
    field_builder::<BooleanBuilder>(builder, 1)?.append_option(summary.contains_nan);
    field_builder::<StringBuilder>(builder, 2)?.append_value(lower);
    field_builder::<StringBuilder>(builder, 3)?.append_value(upper);
    builder.append(true);
    Ok(())
}

fn field_builder<T: ArrayBuilder>(builder: &mut StructBuilder, index: usize) -> Result<&mut T> {
    builder.field_builder::<T>(index).ok_or_else(|| {
        DataFusionError::Internal(format!(
            "Iceberg manifests partition summary builder is missing field {index}"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::{PrimitiveType, timestamp_bound};

    #[test]
    fn nanosecond_bounds_keep_significant_digits_across_the_epoch() {
        assert_eq!(
            timestamp_bound(-100, &PrimitiveType::TimestampNs),
            "1969-12-31T23:59:59.9999999"
        );
        assert_eq!(
            timestamp_bound(1, &PrimitiveType::TimestamptzNs),
            "1970-01-01T00:00:00.000000001+00:00"
        );
    }
}
