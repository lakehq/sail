// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion_common::Result;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource_avro::read_avro_schema_from_reader;
use object_store::{GetResultPayload, ObjectStoreExt};

use crate::formats::avro::AvroSource;
use crate::listing::source::{ListingFileSample, ListingScanInput, ReadFormat};
use crate::listing::utils::{NanosecondTimestamps, try_merge_normalized};

#[derive(Debug, Default, Clone)]
pub struct AvroReadFormat;

#[async_trait::async_trait]
impl ReadFormat for AvroReadFormat {
    async fn infer_compression(
        &self,
        _ctx: &dyn Session,
        _files: &[ListingFileSample<'_>],
    ) -> Result<CompressionTypeVariant> {
        Ok(CompressionTypeVariant::UNCOMPRESSED)
    }

    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/eae7bf4fa1c037c0a065d1f36d0669f5bb97a9cf/datafusion/datasource-avro/src/file_format.rs
    async fn infer_schema(
        &self,
        _ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
        _compression: CompressionTypeVariant,
    ) -> Result<SchemaRef> {
        let mut schemas = vec![];
        for group in files {
            for object in &group.objects {
                let r = group.store.as_ref().get(&object.location).await?;
                let schema = match r.payload {
                    #[cfg(not(target_arch = "wasm32"))]
                    GetResultPayload::File(mut file, _) => read_avro_schema_from_reader(&mut file)?,
                    GetResultPayload::Stream(_) => {
                        // Fetching entire file to get schema is potentially wasteful but required for
                        // stream payloads.
                        let data = r.bytes().await?;
                        read_avro_schema_from_reader(&mut data.as_ref())?
                    }
                };
                schemas.push(schema);
            }
        }
        Ok(Arc::new(try_merge_normalized(
            schemas,
            NanosecondTimestamps::Report,
        )?))
    }
    // SPDX-SnippetEnd

    async fn scan(&self, _ctx: &dyn Session, input: ListingScanInput) -> Result<FileScanConfig> {
        let source = AvroSource::new(input.schema);

        let config = FileScanConfigBuilder::new(input.object_store_url, Arc::new(source))
            .with_file_groups(input.file_groups)
            .with_constraints(input.constraints)
            .with_statistics(input.statistics)
            .with_projection_indices(input.projection)?
            .with_limit(input.limit)
            .with_output_ordering(input.output_ordering)
            .with_preserve_order(input.preserve_order)
            .with_output_partitioning(input.output_partitioning)
            .build();

        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{
        ArrayRef, AsArray, Decimal128Array, Int32Array, RecordBatch, StringArray, StructArray,
        TimestampMicrosecondArray, UnionArray,
    };
    use datafusion::arrow::datatypes::{DataType, Field, Fields, Int64Type, Schema, TimeUnit};
    use datafusion::arrow_avro::writer::WriterBuilder;
    use datafusion::arrow_avro::writer::format::AvroOcfFormat;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion_datasource::PartitionedFile;
    use datafusion_datasource::file::FileSource;
    use futures::StreamExt;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use sail_common_datafusion::schema::nullable_query_schema;

    use super::*;

    #[tokio::test]
    async fn avro_source_handles_situation1_casts_non_null_fields_nulls_and_unions()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let struct_fields: Fields = vec![
            Field::new(
                "y",
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                true,
            ),
            Field::new("z", DataType::Int32, true),
        ]
        .into();
        let union_arr: ArrayRef = Arc::new(UnionArray::try_new(
            [
                (0, Arc::new(Field::new("i", DataType::Int32, false))),
                (1, Arc::new(Field::new("s", DataType::Utf8, false))),
            ]
            .into_iter()
            .collect(),
            vec![0, 1].into(),
            Some(vec![0, 0].into()),
            vec![
                Arc::new(Int32Array::from(vec![7])),
                Arc::new(StringArray::from(vec!["ok"])),
            ],
        )?);
        let physical_schema = Arc::new(Schema::new(vec![
            Field::new("req_int", DataType::Int32, false),
            Field::new("opt_int", DataType::Int32, true),
            Field::new("dec", DataType::Decimal128(10, 2), true),
            Field::new("c", DataType::Struct(struct_fields.clone()), true),
            Field::new("u", union_arr.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&physical_schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![Some(10), None])),
                Arc::new(
                    Decimal128Array::from(vec![Some(1234), Some(5678)])
                        .with_precision_and_scale(10, 2)?,
                ),
                Arc::new(StructArray::try_new(
                    struct_fields,
                    vec![
                        Arc::new(
                            TimestampMicrosecondArray::from(vec![Some(1_000), Some(2_000)])
                                .with_timezone("UTC"),
                        ),
                        Arc::new(Int32Array::from(vec![Some(100), Some(200)])),
                    ],
                    None,
                )?),
                union_arr,
            ],
        )?;

        let mut writer = WriterBuilder::new(physical_schema.as_ref().clone())
            .build::<_, AvroOcfFormat>(Vec::new())?;
        writer.write(&batch)?;
        writer.finish()?;
        let bytes = writer.into_inner();
        let file_size = bytes.len() as u64;

        let inferred_schema = read_avro_schema_from_reader(&mut bytes.as_slice())?;
        let inferred_union = inferred_schema.field_with_name("u")?.data_type().clone();

        let store = Arc::new(InMemory::new());
        let file = PartitionedFile::new("test.avro", file_size);
        store.put(&file.object_meta.location, bytes.into()).await?;

        let target_schema = Arc::new(nullable_query_schema(&Schema::new(vec![
            Field::new("req_int", DataType::Int32, false),
            Field::new("opt_int", DataType::Int64, false),
            Field::new("dec", DataType::Decimal128(18, 2), false),
            Field::new(
                "c",
                DataType::Struct(
                    vec![
                        Field::new(
                            "y",
                            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                            false,
                        ),
                        Field::new("z", DataType::Int64, false),
                    ]
                    .into(),
                ),
                false,
            ),
            Field::new("u", inferred_union, false),
            Field::new("missing", DataType::Utf8, false),
        ])));

        let source = AvroSource::new(Arc::clone(&target_schema)).with_batch_size(1024);
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::clone(&source))
                .build();
        let opener = source.create_file_opener(store, &config, 0)?;
        let mut stream = opener.open(file)?.await?;
        let mut batches = Vec::new();
        while let Some(b) = stream.next().await {
            batches.push(b?);
        }
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].schema(), target_schema);
        assert_eq!(batches[0].column(1).null_count(), 1);
        assert_eq!(
            batches[0].column(1).as_primitive::<Int64Type>().value(0),
            10
        );
        assert_eq!(batches[0].column(5).null_count(), 2);
        Ok(())
    }
}
