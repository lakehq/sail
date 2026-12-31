// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use futures::future::BoxFuture;
use object_store::buffered::BufWriter;
use parquet::arrow::ArrowSchemaConverter;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::arrow::async_writer::{AsyncArrowWriter, AsyncFileWriter};
use parquet::basic::LogicalType;
use parquet::errors::ParquetError;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::{SchemaDescriptor, Type, TypePtr};
use parquet_variant_compute::VariantType;
use sail_common_datafusion::schema_evolution::{
    StructFieldMatching, cast_array_with_schema_evolution_relaxed_tz,
};
use tokio::io::AsyncWriteExt;

use crate::datasource::type_converter::{iceberg_field_id, is_uuid_arrow_field};

/// Use smaller upload buffers while leaving 10% of the 10,000-part limit
/// for the final row group and footer. Keep BufWriter's 10 MiB default for larger files.
pub(super) fn parquet_upload_part_size(target_file_size_bytes: u64) -> usize {
    const SMALL_PART_SIZE: usize = 5 * 1024 * 1024;
    if target_file_size_bytes <= 9_000 * SMALL_PART_SIZE as u64 {
        SMALL_PART_SIZE
    } else {
        10 * 1024 * 1024
    }
}

// Multipart uploads split Bytes without copying. A tail or an in-flight part
// keeps the entire allocation alive until the last slice is dropped.
struct UploadBuffer {
    bytes: Bytes,
    buffered_bytes: Arc<AtomicUsize>,
}

impl AsRef<[u8]> for UploadBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for UploadBuffer {
    fn drop(&mut self) {
        self.buffered_bytes
            .fetch_sub(self.bytes.len(), Ordering::Relaxed);
    }
}

/// Abort uploads abandoned before completion starts, and track buffered upload bytes.
pub(crate) struct ParquetObjectSink {
    output: Option<BufWriter>,
    buffered_bytes: Arc<AtomicUsize>,
}

impl ParquetObjectSink {
    pub(crate) fn new(output: BufWriter, buffered_bytes: Arc<AtomicUsize>) -> Self {
        Self {
            output: Some(output),
            buffered_bytes,
        }
    }
}

impl AsyncFileWriter for ParquetObjectSink {
    fn write(&mut self, bytes: Bytes) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async move {
            let output = self.output.as_mut().ok_or_else(|| {
                ParquetError::General("Iceberg Parquet sink is closed".to_string())
            })?;
            self.buffered_bytes
                .fetch_add(bytes.len(), Ordering::Relaxed);
            let buffer = UploadBuffer {
                bytes,
                buffered_bytes: Arc::clone(&self.buffered_bytes),
            };
            output
                .put(Bytes::from_owner(buffer))
                .await
                .map_err(|error| ParquetError::External(Box::new(error)))
        })
    }

    fn complete(&mut self) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async move {
            let mut output = self.output.take().ok_or_else(|| {
                ParquetError::General("Iceberg Parquet sink is closed".to_string())
            })?;
            output.shutdown().await?;
            Ok(())
        })
    }
}

impl Drop for ParquetObjectSink {
    fn drop(&mut self) {
        if let Some(mut output) = self.output.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(async move {
                if let Err(error) = output.abort().await {
                    log::warn!("Failed to abort Iceberg Parquet upload: {error}");
                }
            });
        }
    }
}

pub struct ParquetFileMeta {
    pub num_rows: u64,
    pub file_size: u64,
    pub parquet_metadata: ParquetMetaData,
}

pub struct ArrowParquetWriter<W: AsyncFileWriter = Vec<u8>> {
    writer: AsyncArrowWriter<W>,
    storage_schema: SchemaRef,
    sink_buffered_bytes: Option<Arc<AtomicUsize>>,
}

impl<W: AsyncFileWriter> ArrowParquetWriter<W> {
    pub fn try_new(
        schema: &datafusion::arrow::datatypes::Schema,
        props: WriterProperties,
        output: W,
    ) -> Result<Self, String> {
        Self::try_new_with_sink_memory(schema, props, output, None)
    }

    pub fn try_new_with_sink_memory(
        schema: &datafusion::arrow::datatypes::Schema,
        props: WriterProperties,
        output: W,
        sink_buffered_bytes: Option<Arc<AtomicUsize>>,
    ) -> Result<Self, String> {
        let fields = schema
            .fields()
            .iter()
            .map(|field| storage_field(field))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        let storage_schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
        let parquet_schema = parquet_schema(&storage_schema, &props)?;
        let options = ArrowWriterOptions::new()
            .with_properties(props)
            .with_parquet_schema(parquet_schema);
        let writer =
            AsyncArrowWriter::try_new_with_options(output, storage_schema.clone(), options)
                .map_err(|e| format!("parquet writer error: {e}"))?;
        Ok(Self {
            writer,
            storage_schema,
            sink_buffered_bytes,
        })
    }

    pub async fn write_batch(
        &mut self,
        batch: &datafusion::arrow::array::RecordBatch,
    ) -> Result<(), String> {
        let projected;
        let batch = if batch.schema() == self.storage_schema {
            batch
        } else {
            let columns = self
                .storage_schema
                .fields()
                .iter()
                .map(|field| {
                    let source = batch
                        .column_by_name(field.name())
                        .ok_or_else(|| format!("Missing Parquet column '{}'", field.name()))?;
                    cast_array_with_schema_evolution_relaxed_tz(
                        source,
                        field,
                        &Default::default(),
                        StructFieldMatching::Name,
                    )
                    .map_err(|error| error.to_string())
                })
                .collect::<Result<Vec<_>, _>>()?;
            projected = RecordBatch::try_new_with_options(
                self.storage_schema.clone(),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
            )
            .map_err(|error| error.to_string())?;
            &projected
        };
        self.writer
            .write(batch)
            .await
            .map_err(|e| format!("parquet write: {e}"))
    }

    pub fn estimated_size(&self) -> u64 {
        self.writer
            .bytes_written()
            .saturating_add(self.writer.in_progress_size()) as u64
    }

    pub fn in_progress_size(&self) -> usize {
        self.writer.in_progress_size()
    }

    pub fn memory_size(&self) -> usize {
        self.writer.memory_size().saturating_add(
            self.sink_buffered_bytes
                .as_ref()
                .map_or(0, |bytes| bytes.load(Ordering::Relaxed)),
        )
    }

    pub async fn flush(&mut self) -> Result<(), String> {
        self.writer
            .flush()
            .await
            .map_err(|e| format!("parquet flush: {e}"))
    }

    pub async fn close(mut self) -> Result<(W, ParquetFileMeta), String> {
        let metadata = self
            .writer
            .finish()
            .await
            .map_err(|e| format!("parquet finish: {e}"))?;
        let file_size = self.writer.bytes_written() as u64;
        let num_rows = metadata.file_metadata().num_rows() as u64;
        Ok((
            self.writer.into_inner(),
            ParquetFileMeta {
                num_rows,
                file_size,
                parquet_metadata: metadata,
            },
        ))
    }
}

fn parquet_schema(
    schema: &Schema,
    properties: &WriterProperties,
) -> Result<SchemaDescriptor, String> {
    let mut variant_ids = HashSet::new();
    let mut uuid_ids = HashSet::new();
    for field in schema.flattened_fields() {
        if field.has_valid_extension_type::<VariantType>() {
            let field_id = iceberg_field_id(field)
                .map_err(|error| error.to_string())?
                .ok_or_else(|| {
                    format!("Missing Iceberg field ID for Variant '{}'", field.name())
                })?;
            variant_ids.insert(field_id);
        }
        if is_uuid_arrow_field(field) {
            let field_id = iceberg_field_id(field)
                .map_err(|error| error.to_string())?
                .ok_or_else(|| format!("Missing Iceberg field ID for UUID '{}'", field.name()))?;
            uuid_ids.insert(field_id);
        }
    }
    let parquet_schema = ArrowSchemaConverter::new()
        .with_coerce_types(properties.coerce_types())
        .convert(schema)
        .map_err(|error| error.to_string())?;
    if variant_ids.is_empty() && uuid_ids.is_empty() {
        return Ok(parquet_schema);
    }
    // Field IDs identify logical types through Parquet's list/map wrapper groups.
    Ok(SchemaDescriptor::new(annotate_iceberg_types(
        &parquet_schema.root_schema_ptr(),
        &variant_ids,
        &uuid_ids,
    )?))
}

fn annotate_iceberg_types(
    parquet_type: &TypePtr,
    variant_ids: &HashSet<i32>,
    uuid_ids: &HashSet<i32>,
) -> Result<TypePtr, String> {
    let info = parquet_type.get_basic_info();
    if parquet_type.is_primitive() {
        if info.has_id() && uuid_ids.contains(&info.id()) {
            return Type::primitive_type_builder(info.name(), parquet_type.get_physical_type())
                .with_length(16)
                .with_repetition(info.repetition())
                .with_logical_type(Some(LogicalType::Uuid))
                .with_id(Some(info.id()))
                .build()
                .map(Arc::new)
                .map_err(|error| error.to_string());
        }
        return Ok(parquet_type.clone());
    }
    let logical_type = if info.has_id() && variant_ids.contains(&info.id()) {
        Some(LogicalType::variant(None))
    } else {
        info.logical_type_ref().cloned()
    };
    let fields = parquet_type
        .get_fields()
        .iter()
        .map(|field| annotate_iceberg_types(field, variant_ids, uuid_ids))
        .collect::<Result<Vec<_>, _>>()?;
    let mut builder = Type::group_type_builder(info.name())
        .with_fields(fields)
        .with_converted_type(info.converted_type())
        .with_logical_type(logical_type)
        .with_id(info.has_id().then(|| info.id()));
    if info.has_repetition() {
        builder = builder.with_repetition(info.repetition());
    }
    builder
        .build()
        .map(Arc::new)
        .map_err(|error| error.to_string())
}

fn storage_field(field: &Field) -> Result<Option<Field>, String> {
    let data_type = match field.data_type() {
        DataType::Null => return Ok(None),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| storage_field(field))
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .flatten()
                .collect::<Vec<_>>()
                .into(),
        ),
        DataType::List(element)
        | DataType::LargeList(element)
        | DataType::FixedSizeList(element, _) => {
            let element = Arc::new(storage_field(element)?.ok_or_else(|| {
                "Cannot write an Iceberg list with unknown elements to Parquet".to_string()
            })?);
            match field.data_type() {
                DataType::LargeList(_) => DataType::LargeList(element),
                DataType::FixedSizeList(_, size) => DataType::FixedSizeList(element, *size),
                _ => DataType::List(element),
            }
        }
        DataType::Map(entries, sorted) => {
            let entries = storage_field(entries)?.ok_or("Missing Iceberg map entry type")?;
            if !matches!(entries.data_type(), DataType::Struct(fields) if fields.len() == 2) {
                return Err(
                    "Cannot write an Iceberg map with unknown keys or values to Parquet"
                        .to_string(),
                );
            }
            DataType::Map(Arc::new(entries), *sorted)
        }
        other => other.clone(),
    };
    Ok(Some(field.clone().with_data_type(data_type)))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
    use parquet::basic::Repetition;

    use super::*;

    #[test]
    fn upload_part_size_leaves_room_for_file_rollover() {
        const MIB: u64 = 1024 * 1024;
        let threshold = 9_000 * 5 * MIB;
        assert_eq!(parquet_upload_part_size(512 * MIB), 5 * 1024 * 1024);
        assert_eq!(parquet_upload_part_size(threshold), 5 * 1024 * 1024);
        assert_eq!(parquet_upload_part_size(threshold + 1), 10 * 1024 * 1024);

        let part_size = parquet_upload_part_size(64 * 1024 * MIB) as u64;
        assert_eq!((60 * 1024 * MIB).div_ceil(part_size), 6_144);
    }

    #[tokio::test]
    async fn multipart_slices_retain_the_full_upload_buffer() -> parquet::errors::Result<()> {
        use object_store::memory::InMemory;
        use object_store::path::Path;

        let buffered = Arc::new(AtomicUsize::new(0));
        let part_size = parquet_upload_part_size(512 * 1024 * 1024);
        let output = BufWriter::with_capacity(
            Arc::new(InMemory::new()),
            Path::from("data.parquet"),
            part_size,
        );
        let mut sink = ParquetObjectSink::new(output, Arc::clone(&buffered));
        let len = part_size + 1;
        sink.write(Bytes::from(vec![0; len])).await?;
        assert_eq!(buffered.load(Ordering::Relaxed), len);
        sink.complete().await?;
        assert_eq!(buffered.load(Ordering::Relaxed), 0);
        Ok(())
    }

    #[test]
    fn uuid_annotations_distinguish_fixed_fields_and_round_trip_nested_schemas()
    -> Result<(), String> {
        use crate::datasource::type_converter::{arrow_schema_to_iceberg, iceberg_schema_to_arrow};
        use crate::spec::{NestedField, PrimitiveType, Type as IcebergType};
        let iceberg = crate::spec::Schema::builder()
            .with_fields(vec![
                Arc::new(NestedField::optional(
                    1,
                    "uuid",
                    IcebergType::Primitive(PrimitiveType::Uuid),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "fixed",
                    IcebergType::Primitive(PrimitiveType::Fixed(16)),
                )),
                Arc::new(NestedField::optional(
                    3,
                    "items",
                    IcebergType::List(crate::spec::ListType::new(Arc::new(NestedField::optional(
                        4,
                        "element",
                        IcebergType::Primitive(PrimitiveType::Uuid),
                    )))),
                )),
            ])
            .build()?;
        let arrow = iceberg_schema_to_arrow(&iceberg).map_err(|error| error.to_string())?;
        let round_trip = arrow_schema_to_iceberg(&arrow).map_err(|error| error.to_string())?;
        assert_eq!(round_trip, iceberg);
        let parquet = parquet_schema(&arrow, &WriterProperties::builder().build())?;
        let fields = parquet.root_schema().get_fields();
        assert_eq!(
            fields[0].get_basic_info().logical_type_ref(),
            Some(&LogicalType::Uuid)
        );
        assert_eq!(fields[1].get_basic_info().logical_type_ref(), None);
        assert_eq!(
            fields[2].get_fields()[0].get_fields()[0]
                .get_basic_info()
                .logical_type_ref(),
            Some(&LogicalType::Uuid)
        );
        Ok(())
    }

    #[test]
    fn variant_annotations_follow_field_ids_through_nested_types() -> Result<(), String> {
        let field = |name: &str, data_type: DataType, nullable: bool, id: i32| {
            Field::new(name, data_type, nullable).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                id.to_string(),
            )]))
        };
        for shredded in [false, true] {
            let storage_type = DataType::Struct(
                vec![
                    Field::new("metadata", DataType::Binary, false),
                    if shredded {
                        Field::new("typed_value", DataType::Int64, true)
                    } else {
                        Field::new("value", DataType::Binary, false)
                    },
                ]
                .into(),
            );
            let variant = |name: &str, id: i32| {
                field(name, storage_type.clone(), true, id).with_extension_type(VariantType)
            };
            let schema = Schema::new(vec![
                variant("payload", 1),
                field(
                    "wrapper",
                    DataType::Struct(vec![variant("payload", 3)].into()),
                    true,
                    2,
                ),
                field(
                    "items",
                    DataType::List(Arc::new(variant("element", 5))),
                    true,
                    4,
                ),
                field(
                    "properties",
                    DataType::Map(
                        Arc::new(Field::new(
                            "entries",
                            DataType::Struct(
                                vec![field("key", DataType::Utf8, false, 7), variant("value", 8)]
                                    .into(),
                            ),
                            false,
                        )),
                        false,
                    ),
                    true,
                    6,
                ),
                field("plain_struct", storage_type, true, 9),
            ]);
            let parquet = parquet_schema(&schema, &WriterProperties::builder().build())?;
            let roots = parquet.root_schema().get_fields();
            let variants = [
                (&roots[0], 1),
                (&roots[1].get_fields()[0], 3),
                (&roots[2].get_fields()[0].get_fields()[0], 5),
                (&roots[3].get_fields()[0].get_fields()[1], 8),
            ];
            for (variant, id) in variants {
                let info = variant.get_basic_info();
                assert_eq!(info.id(), id);
                assert_eq!(info.repetition(), Repetition::OPTIONAL);
                assert_eq!(info.logical_type_ref(), Some(&LogicalType::variant(None)));
                assert_eq!(variant.get_fields()[0].name(), "metadata");
            }
            assert_eq!(roots[1].get_basic_info().logical_type_ref(), None);
            assert_eq!(
                roots[2].get_basic_info().logical_type_ref(),
                Some(&LogicalType::List)
            );
            assert_eq!(
                roots[3].get_basic_info().logical_type_ref(),
                Some(&LogicalType::Map)
            );
            assert_eq!(roots[4].get_basic_info().logical_type_ref(), None);
        }
        Ok(())
    }
}
