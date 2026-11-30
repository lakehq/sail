// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::config::{CsvOptions, TableParquetOptions};
use datafusion::common::parsers::CompressionTypeVariant;
use datafusion::common::{Constraints, Result, Statistics, plan_datafusion_err, plan_err};
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::parquet::{
    CachedParquetFileReaderFactory, ParquetFileReaderFactory,
};
use datafusion::datasource::physical_plan::{
    FileScanConfig, FileScanConfigBuilder, FileSource, JsonSource, ParquetSource,
};
use datafusion::datasource::source::{DataSource, DataSourceExec};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::TaskContext;
use datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion_proto::generated::datafusion_common as gen_datafusion_common;
use datafusion_proto::physical_plan::from_proto::parse_protobuf_file_scan_config;
use datafusion_proto::physical_plan::to_proto::serialize_file_scan_config;
use datafusion_proto::physical_plan::{PhysicalPlanDecodeContext, PhysicalProtoConverterExtension};
use sail_cache::scope::scoped_file_metadata_cache;
use sail_common_datafusion::array::record_batch::{read_record_batches, write_record_batches};
use sail_common_datafusion::input_file::InputFileMetadataSource;
use sail_common_datafusion::schema_evolution::{
    SchemaEvolutionCastColumnExpr, SchemaEvolutionCastMode,
    SchemaEvolutionPhysicalExprAdapterFactoryWithMatching, StructFieldMatching,
};
use sail_data_source::formats::arrow::ArrowSource;
use sail_data_source::formats::avro::AvroSource;
use sail_data_source::formats::binary::source::BinarySource;
use sail_data_source::formats::csv::CsvSource;
use sail_data_source::formats::text::source::TextSource;
use sail_delta_lake::spec::ColumnMetadataKey;
use sail_iceberg::datasource::imported_source::IcebergImportedFileSource;
use sail_physical_plan::data_source::RemoteDataSourceExec;
use sail_physical_plan::remote_checkpoint::CheckpointDataSource;

use super::RemoteExecutionCodec;
use crate::plan::r#gen;
use crate::plan::r#gen::extended_physical_plan_node::NodeKind;
use crate::proto::decode::{
    try_decode_field_ref, try_decode_message, try_decode_physical_expr_with_converter,
    try_decode_physical_plan_with_converter, try_decode_schema,
};
use crate::proto::encode::{
    try_encode_field_ref, try_encode_message, try_encode_physical_expr_with_converter,
    try_encode_physical_plan_with_converter, try_encode_schema,
};

impl RemoteExecutionCodec {
    pub(super) fn decode_memory(
        &self,
        node: r#gen::MemoryExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::MemoryExecNode {
            partitions,
            schema,
            projection,
            show_sizes,
            sort_information,
            limit,
            output_partitioning,
        } = node;
        let schema = try_decode_schema(&schema)?;
        let partitions = partitions
            .into_iter()
            .map(|x| read_record_batches(&x))
            .collect::<Result<Vec<_>>>()?;
        let projection = projection.map(|x| x.columns.into_iter().map(|c| c as usize).collect());
        let sort_information =
            self.try_decode_lex_orderings(&sort_information, &schema, ctx, proto_converter)?;
        let source = MemorySourceConfig::try_new(&partitions, Arc::new(schema), projection)?
            .with_show_sizes(show_sizes)
            .try_with_sort_information(sort_information)?
            .with_limit(limit.map(|x| x as usize));
        let scan = DataSourceExec::new(Arc::new(source));
        let scan = if output_partitioning.is_empty() {
            scan
        } else {
            let output_partitioning = self.try_decode_partitioning(
                &output_partitioning,
                &scan.schema(),
                ctx,
                proto_converter,
            )?;
            scan.with_partitioning(output_partitioning)
        };
        Ok(Arc::new(scan))
    }

    pub(super) fn decode_nd_json(
        &self,
        node: r#gen::NdJsonExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::NdJsonExecNode {
            base_config,
            file_compression_type,
        } = node;
        let file_compression_type: FileCompressionType =
            self.try_decode_file_compression_type(file_compression_type)?;
        let base_config = try_decode_message(&base_config)?;
        let table_schema = FileScanConfig::parse_table_schema_from_proto(&base_config)?;
        let source = parse_protobuf_file_scan_config(
            &base_config,
            &PhysicalPlanDecodeContext::new(ctx, self),
            proto_converter,
            Arc::new(JsonSource::new(table_schema)),
        )?;
        let source = FileScanConfigBuilder::from(source)
            .with_file_compression_type(file_compression_type)
            .build();
        Ok(Arc::new(DataSourceExec::new(Arc::new(source))))
    }

    pub(super) fn decode_csv(
        &self,
        node: r#gen::CsvExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::CsvExecNode {
            base_config,
            options,
        } = node;
        let base_config = try_decode_message(&base_config)?;
        let table_schema = FileScanConfig::parse_table_schema_from_proto(&base_config)?;
        let options = try_decode_message::<gen_datafusion_common::CsvOptions>(&options)?;
        let csv_options: CsvOptions = (&options).try_into()?;
        let file_compression_type: FileCompressionType = csv_options.compression.into();
        let source = CsvSource::new(table_schema).with_csv_options(csv_options);
        let source = parse_protobuf_file_scan_config(
            &base_config,
            &PhysicalPlanDecodeContext::new(ctx, self),
            proto_converter,
            Arc::new(source),
        )?;
        let source = FileScanConfigBuilder::from(source)
            .with_file_compression_type(file_compression_type)
            .build();
        Ok(Arc::new(DataSourceExec::new(Arc::new(source))))
    }

    pub(super) fn decode_parquet(
        &self,
        node: r#gen::ParquetExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::ParquetExecNode {
            base_config,
            options,
            predicate,
            output_partitioning,
            struct_field_matching,
            cast_mode,
            virtual_columns,
        } = node;
        let mut base_config = try_decode_message(&base_config)?;
        let table_schema = FileScanConfig::parse_table_schema_from_proto(&base_config)?;
        let virtual_columns = virtual_columns
            .iter()
            .map(|column| try_decode_field_ref(column))
            .collect::<Result<Vec<_>>>()?;
        let mut names = table_schema
            .table_schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<std::collections::HashSet<_>>();
        for field in &virtual_columns {
            datafusion::datasource::physical_plan::parquet::ParquetVirtualColumn::try_from(field)?;
            if !names.insert(field.name().clone()) {
                return plan_err!("Duplicate Parquet virtual column '{}'", field.name());
            }
        }
        let table_schema = TableSchema::builder(Arc::clone(table_schema.file_schema()))
            .with_table_partition_cols(table_schema.table_partition_cols().clone())
            .with_virtual_columns(virtual_columns)
            .build();
        // DataFusion's base config omits virtual fields, but expression
        // decoding needs the complete file/partition/virtual schema.
        base_config.schema = Some(table_schema.table_schema().as_ref().try_into()?);
        let predicate_schema = Arc::clone(table_schema.table_schema());
        let options = try_decode_message::<gen_datafusion_common::TableParquetOptions>(&options)?;
        let options: TableParquetOptions = (&options).try_into()?;
        let predicate = predicate
            .map(|predicate| {
                try_decode_physical_expr_with_converter(
                    ctx,
                    self,
                    proto_converter,
                    &predicate,
                    predicate_schema.as_ref(),
                )
            })
            .transpose()?;
        let object_store_url = match base_config.object_store_url.is_empty() {
            false => datafusion::execution::object_store::ObjectStoreUrl::parse(
                &base_config.object_store_url,
            )?,
            true => datafusion::execution::object_store::ObjectStoreUrl::local_filesystem(),
        };
        let store = ctx.runtime_env().object_store(&object_store_url)?;
        let metadata_cache = scoped_file_metadata_cache(
            ctx.runtime_env().cache_manager.get_file_metadata_cache(),
            &object_store_url,
            &ctx.session_id(),
        );
        let cast_mode = Self::try_decode_schema_evolution_cast_mode(cast_mode)?;
        let cached_reader = CachedParquetFileReaderFactory::new(store, metadata_cache);
        let reader_factory: Arc<dyn ParquetFileReaderFactory> = if cast_mode
            == SchemaEvolutionCastMode::Parquet
        {
            Arc::new(sail_data_source::formats::parquet::ListingParquetReaderFactory(cached_reader))
        } else {
            Arc::new(cached_reader)
        };
        let mut source = ParquetSource::new(table_schema)
            .with_parquet_file_reader_factory(reader_factory)
            .with_table_parquet_options(options);
        if let Some(predicate) = predicate {
            source = source.with_predicate(predicate);
        }
        let source = parse_protobuf_file_scan_config(
            &base_config,
            &PhysicalPlanDecodeContext::new(ctx, self),
            proto_converter,
            Arc::new(source),
        )?;
        let struct_field_matching = Self::try_decode_struct_field_matching(struct_field_matching)?;
        let adapter_factory = SchemaEvolutionPhysicalExprAdapterFactoryWithMatching::with_cast_mode(
            struct_field_matching,
            cast_mode,
        );
        let source = FileScanConfigBuilder::from(source)
            .with_expr_adapter(Some(Arc::new(adapter_factory)))
            .build();
        let scan = DataSourceExec::new(Arc::new(source));
        let scan = if output_partitioning.is_empty() {
            scan
        } else {
            let output_partitioning = self.try_decode_partitioning(
                &output_partitioning,
                &scan.schema(),
                ctx,
                proto_converter,
            )?;
            scan.with_partitioning(output_partitioning)
        };
        Ok(Arc::new(scan))
    }

    pub(super) fn decode_arrow(
        &self,
        node: r#gen::ArrowExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::ArrowExecNode {
            base_config,
            struct_field_matching,
        } = node;
        let base_config = try_decode_message(&base_config)?;
        let table_schema = FileScanConfig::parse_table_schema_from_proto(&base_config)?;
        let field_matching = Self::try_decode_struct_field_matching(struct_field_matching)?;
        let source = parse_protobuf_file_scan_config(
            &base_config,
            &PhysicalPlanDecodeContext::new(ctx, self),
            proto_converter,
            Arc::new(
                ArrowSource::new_file_source(table_schema).with_field_matching(field_matching),
            ),
        )?;
        Ok(Arc::new(DataSourceExec::new(Arc::new(source))))
    }

    pub(super) fn decode_text(
        &self,
        node: r#gen::TextExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::TextExecNode {
            base_config,
            file_compression_type,
            whole_text,
            line_sep,
        } = node;
        let file_compression_type: FileCompressionType =
            self.try_decode_file_compression_type(file_compression_type)?;
        let line_sep: Option<u8> = match line_sep {
            None => None,
            Some(bytes) if bytes.is_empty() => None,
            Some(bytes) if bytes.len() == 1 => Some(bytes[0]),
            Some(bytes) => {
                return plan_err!(
                    "try_decode: line separator must be a single byte or empty, got: {bytes:?}"
                );
            }
        };
        let base_config = try_decode_message(&base_config)?;
        let table_schema = FileScanConfig::parse_table_schema_from_proto(&base_config)?;
        let source = parse_protobuf_file_scan_config(
            &base_config,
            &PhysicalPlanDecodeContext::new(ctx, self),
            proto_converter,
            Arc::new(TextSource::new(table_schema, whole_text, line_sep)),
        )?;
        let source = FileScanConfigBuilder::from(source)
            .with_file_compression_type(file_compression_type)
            .build();
        Ok(Arc::new(DataSourceExec::new(Arc::new(source))))
    }

    pub(super) fn decode_binary_source(
        &self,
        node: r#gen::BinarySourceExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::BinarySourceExecNode { base_config } = node;
        let base_config = try_decode_message(&base_config)?;
        let table_schema = FileScanConfig::parse_table_schema_from_proto(&base_config)?;
        let source = parse_protobuf_file_scan_config(
            &base_config,
            &PhysicalPlanDecodeContext::new(ctx, self),
            proto_converter,
            Arc::new(BinarySource::new(table_schema)),
        )?;
        let source = FileScanConfigBuilder::from(source).build();
        Ok(Arc::new(DataSourceExec::new(Arc::new(source))))
    }

    pub(super) fn decode_iceberg_imported(
        &self,
        node: r#gen::IcebergImportedExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::IcebergImportedExecNode {
            base_config,
            format,
        } = node;
        if format != "avro" {
            return plan_err!("Unsupported imported Iceberg file format: {format}");
        }
        let base_config = try_decode_message(&base_config)?;
        let table_schema = FileScanConfig::parse_table_schema_from_proto(&base_config)?;
        let source = parse_protobuf_file_scan_config(
            &base_config,
            &PhysicalPlanDecodeContext::new(ctx, self),
            proto_converter,
            Arc::new(IcebergImportedFileSource::new(table_schema)),
        )?;
        Ok(Arc::new(DataSourceExec::new(Arc::new(source))))
    }

    pub(super) fn decode_avro(
        &self,
        node: r#gen::AvroExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::AvroExecNode {
            base_config,
            struct_field_matching,
        } = node;
        let base_config = try_decode_message(&base_config)?;
        let table_schema = FileScanConfig::parse_table_schema_from_proto(&base_config)?;
        let field_matching = Self::try_decode_struct_field_matching(struct_field_matching)?;
        let source = parse_protobuf_file_scan_config(
            &base_config,
            &PhysicalPlanDecodeContext::new(ctx, self),
            proto_converter,
            Arc::new(AvroSource::new(table_schema).with_field_matching(field_matching)),
        )?;
        Ok(Arc::new(DataSourceExec::new(Arc::new(source))))
    }

    pub(super) fn decode_input_file_metadata(
        &self,
        node: r#gen::InputFileMetadataExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::InputFileMetadataExecNode { projection_plan } = node;
        let projection_plan =
            try_decode_physical_plan_with_converter(ctx, self, proto_converter, &projection_plan)?;
        let projection = projection_plan
            .downcast_ref::<ProjectionExec>()
            .ok_or_else(|| {
                plan_datafusion_err!("InputFileMetadataExecNode payload is not a ProjectionExec")
            })?;
        let scan = projection
            .input()
            .downcast_ref::<DataSourceExec>()
            .ok_or_else(|| {
                plan_datafusion_err!(
                    "InputFileMetadataExecNode projection input is not a DataSourceExec"
                )
            })?;
        let config = scan
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .ok_or_else(|| {
                plan_datafusion_err!("InputFileMetadataExecNode input is not a file scan")
            })?;
        let source = Arc::new(InputFileMetadataSource::try_new_with_projection(
            Arc::clone(&config.file_source),
            projection.projection_expr().clone(),
        )?) as Arc<dyn FileSource>;
        let statistics = Statistics::new_unknown(source.table_schema().table_schema());
        let mut config = FileScanConfigBuilder::from(config.clone())
            .with_source(source)
            .with_statistics(statistics)
            .with_output_ordering(Vec::new())
            .with_output_partitioning(None)
            .build();
        config.constraints = Constraints::default();
        Ok(Arc::new(DataSourceExec::new(Arc::new(config))))
    }

    pub(super) fn encode_remote_data_source(
        &self,
        data_source: &RemoteDataSourceExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        let data_source = data_source.data_source();
        let (source, output_partitioning) =
            if let Some(checkpoint) = data_source.downcast_ref::<CheckpointDataSource>() {
                (
                    checkpoint.source(),
                    self.try_encode_partitioning(
                        checkpoint.checkpoint_partitioning(),
                        proto_converter,
                    )?,
                )
            } else {
                (data_source, Vec::new())
            };
        let node = if let Some(file_scan) = source.downcast_ref::<FileScanConfig>() {
            let file_source = file_scan.file_source();
            if let Some(metadata_source) = file_source.downcast_ref::<InputFileMetadataSource>() {
                let mut source_config = file_scan.clone();
                source_config.file_source = Arc::clone(metadata_source.file_source());
                let source_scan = DataSourceExec::new(Arc::new(source_config));
                let remote_scan =
                    Arc::new(RemoteDataSourceExec::new(&source_scan)) as Arc<dyn ExecutionPlan>;
                let projection = Arc::new(ProjectionExec::try_new(
                    metadata_source
                        .metadata_projection()
                        .as_ref()
                        .iter()
                        .cloned(),
                    remote_scan,
                )?) as Arc<dyn ExecutionPlan>;
                let projection_plan =
                    try_encode_physical_plan_with_converter(self, proto_converter, projection)?;
                NodeKind::InputFileMetadata(r#gen::InputFileMetadataExecNode { projection_plan })
            } else if let Some(text_source) = file_source.downcast_ref::<TextSource>() {
                let base_config = try_encode_message(serialize_file_scan_config(
                    file_scan,
                    self,
                    proto_converter,
                )?)?;
                let file_compression_type =
                    self.try_encode_file_compression_type(file_scan.file_compression_type)?;
                NodeKind::Text(r#gen::TextExecNode {
                    base_config,
                    file_compression_type,
                    whole_text: text_source.whole_text(),
                    line_sep: text_source.line_sep().map(|x| vec![x]),
                })
            } else if file_source.is::<BinarySource>() {
                let base_config = try_encode_message(serialize_file_scan_config(
                    file_scan,
                    self,
                    proto_converter,
                )?)?;
                NodeKind::BinarySource(r#gen::BinarySourceExecNode { base_config })
            } else if let Some(csv_source) = file_source.downcast_ref::<CsvSource>() {
                let base_config = try_encode_message(serialize_file_scan_config(
                    file_scan,
                    self,
                    proto_converter,
                )?)?;
                let mut csv_options = csv_source.options().clone();
                csv_options.compression = file_scan.file_compression_type.into();
                let options =
                    try_encode_message(gen_datafusion_common::CsvOptions::try_from(&csv_options)?)?;
                NodeKind::Csv(r#gen::CsvExecNode {
                    base_config,
                    options,
                })
            } else if let Some(parquet_source) = file_source.downcast_ref::<ParquetSource>() {
                // The Parquet node carries the adapter configuration separately.
                let mut base_scan = file_scan.clone();
                base_scan.expr_adapter_factory = None;
                let base_config = try_encode_message(serialize_file_scan_config(
                    &base_scan,
                    self,
                    proto_converter,
                )?)?;
                let options = gen_datafusion_common::TableParquetOptions::try_from(
                    parquet_source.table_parquet_options(),
                )?;
                let options = try_encode_message(options)?;
                let predicate = parquet_source
                    .filter()
                    .map(|predicate| {
                        try_encode_physical_expr_with_converter(self, proto_converter, &predicate)
                    })
                    .transpose()?;
                let (struct_field_matching, cast_mode) =
                    Self::parquet_schema_evolution_modes(file_scan)?;
                NodeKind::Parquet(r#gen::ParquetExecNode {
                    base_config,
                    options,
                    predicate,
                    output_partitioning,
                    struct_field_matching: Self::try_encode_struct_field_matching(
                        struct_field_matching,
                    ),
                    cast_mode: Self::try_encode_schema_evolution_cast_mode(cast_mode),
                    virtual_columns: parquet_source
                        .table_schema()
                        .virtual_columns()
                        .iter()
                        .map(try_encode_field_ref)
                        .collect::<Result<Vec<_>>>()?,
                })
            } else if file_source.is::<JsonSource>() {
                let base_config = try_encode_message(serialize_file_scan_config(
                    file_scan,
                    self,
                    proto_converter,
                )?)?;
                let file_compression_type =
                    self.try_encode_file_compression_type(file_scan.file_compression_type)?;
                NodeKind::NdJson(r#gen::NdJsonExecNode {
                    base_config,
                    file_compression_type,
                })
            } else if let Some(arrow_source) = file_source.downcast_ref::<ArrowSource>() {
                let base_config = try_encode_message(serialize_file_scan_config(
                    file_scan,
                    self,
                    proto_converter,
                )?)?;
                let struct_field_matching =
                    Self::try_encode_struct_field_matching(arrow_source.field_matching());
                NodeKind::Arrow(r#gen::ArrowExecNode {
                    base_config,
                    struct_field_matching,
                })
            } else if file_source.is::<IcebergImportedFileSource>() {
                let base_config = try_encode_message(serialize_file_scan_config(
                    file_scan,
                    self,
                    proto_converter,
                )?)?;
                NodeKind::IcebergImported(r#gen::IcebergImportedExecNode {
                    base_config,
                    format: "avro".into(),
                })
            } else if let Some(avro_source) = file_source.downcast_ref::<AvroSource>() {
                let base_config = try_encode_message(serialize_file_scan_config(
                    file_scan,
                    self,
                    proto_converter,
                )?)?;
                let struct_field_matching =
                    Self::try_encode_struct_field_matching(avro_source.field_matching());
                NodeKind::Avro(r#gen::AvroExecNode {
                    base_config,
                    struct_field_matching,
                })
            } else {
                return plan_err!("unsupported data source node: {data_source:?}");
            }
        } else if let Some(memory) = source.downcast_ref::<MemorySourceConfig>() {
            // `memory.schema()` is the schema after projection.
            // We must use the original schema here.
            let schema = memory.original_schema();
            let partitions = memory
                .partitions()
                .iter()
                .map(|x| write_record_batches(x, schema.as_ref()))
                .collect::<Result<_>>()?;
            let projection = memory
                .projection()
                .as_ref()
                .map(|x| r#gen::PhysicalProjection {
                    columns: x.iter().map(|c| *c as u64).collect(),
                });
            let schema = try_encode_schema(schema.as_ref())?;
            let sort_information =
                self.try_encode_lex_orderings(memory.sort_information(), proto_converter)?;
            NodeKind::Memory(r#gen::MemoryExecNode {
                partitions,
                schema,
                projection,
                show_sizes: memory.show_sizes(),
                sort_information,
                limit: memory.fetch().map(|x| x as u64),
                output_partitioning,
            })
        } else {
            return plan_err!("unsupported data source node: {data_source:?}");
        };
        Ok(node)
    }

    fn parquet_struct_field_matching(file_scan: &FileScanConfig) -> StructFieldMatching {
        fn field_or_descendant_contains_metadata(field: &Field, keys: &[&str]) -> bool {
            if keys.iter().any(|key| field.metadata().contains_key(key)) {
                return true;
            }
            match field.data_type() {
                DataType::Struct(fields) => fields
                    .iter()
                    .any(|field| field_or_descendant_contains_metadata(field, keys)),
                DataType::List(field)
                | DataType::LargeList(field)
                | DataType::FixedSizeList(field, _)
                | DataType::Map(field, _) => {
                    field_or_descendant_contains_metadata(field.as_ref(), keys)
                }
                _ => false,
            }
        }

        let fields = file_scan
            .file_source()
            .table_schema()
            .file_schema()
            .fields();
        let has_metadata = |keys: &[&str]| {
            fields
                .iter()
                .any(|field| field_or_descendant_contains_metadata(field, keys))
        };

        // `PARQUET:field_id` is present in both Delta name and ID modes, so prefer
        // the mode-specific Delta metadata before using it as a generic fallback.
        if has_metadata(&[
            ColumnMetadataKey::ColumnMappingId.as_ref(),
            ColumnMetadataKey::ParquetFieldId.as_ref(),
        ]) {
            StructFieldMatching::FieldId
        } else if has_metadata(&[ColumnMetadataKey::ColumnMappingPhysicalName.as_ref()]) {
            StructFieldMatching::PhysicalName
        } else if has_metadata(&[PARQUET_FIELD_ID_META_KEY]) {
            StructFieldMatching::FieldId
        } else {
            StructFieldMatching::Name
        }
    }

    pub(super) fn parquet_schema_evolution_modes(
        file_scan: &FileScanConfig,
    ) -> Result<(StructFieldMatching, SchemaEvolutionCastMode)> {
        let Some(factory) = file_scan.expr_adapter_factory.as_ref() else {
            return Ok((
                Self::parquet_struct_field_matching(file_scan),
                SchemaEvolutionCastMode::Strict,
            ));
        };

        let field_name = "__sail_schema_evolution_codec_probe";
        let field_id = "1";
        // Every supported identity resolves the same field, while the type difference
        // forces the adapter to expose its matching and cast modes through a cast.
        let logical_field =
            Field::new(field_name, DataType::Int64, true).with_metadata(HashMap::from([
                (
                    ColumnMetadataKey::ColumnMappingPhysicalName
                        .as_ref()
                        .to_string(),
                    field_name.to_string(),
                ),
                (
                    ColumnMetadataKey::ColumnMappingId.as_ref().to_string(),
                    field_id.to_string(),
                ),
            ]));
        let physical_field = Field::new(field_name, DataType::Int32, true).with_metadata(
            HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), field_id.to_string())]),
        );
        let logical_schema = Arc::new(Schema::new(vec![logical_field]));
        let physical_schema = Arc::new(Schema::new(vec![physical_field]));
        let adapter = factory.create(logical_schema, physical_schema)?;
        let rewritten = adapter.rewrite(Arc::new(Column::new(field_name, 0)))?;
        if let Some(cast) = rewritten.downcast_ref::<SchemaEvolutionCastColumnExpr>() {
            return Ok((cast.matching(), cast.cast_mode()));
        }

        Ok((
            Self::parquet_struct_field_matching(file_scan),
            SchemaEvolutionCastMode::Strict,
        ))
    }

    fn try_decode_file_compression_type(&self, variant: i32) -> Result<FileCompressionType> {
        Ok(self.try_decode_compression_type_variant(variant)?.into())
    }

    pub(super) fn try_decode_compression_type_variant(
        &self,
        variant: i32,
    ) -> Result<CompressionTypeVariant> {
        let variant = r#gen::CompressionTypeVariant::try_from(variant)
            .map_err(|e| plan_datafusion_err!("failed to decode compression type variant: {e}"))?;
        let variant = match variant {
            r#gen::CompressionTypeVariant::Gzip => CompressionTypeVariant::GZIP,
            r#gen::CompressionTypeVariant::Bzip2 => CompressionTypeVariant::BZIP2,
            r#gen::CompressionTypeVariant::Xz => CompressionTypeVariant::XZ,
            r#gen::CompressionTypeVariant::Zstd => CompressionTypeVariant::ZSTD,
            r#gen::CompressionTypeVariant::Uncompressed => CompressionTypeVariant::UNCOMPRESSED,
        };
        Ok(variant)
    }

    fn try_encode_file_compression_type(
        &self,
        file_compression_type: FileCompressionType,
    ) -> Result<i32> {
        let variant: CompressionTypeVariant = file_compression_type.into();
        self.try_encode_compression_type_variant(variant)
    }

    pub(super) fn try_encode_compression_type_variant(
        &self,
        variant: CompressionTypeVariant,
    ) -> Result<i32> {
        let variant = match variant {
            CompressionTypeVariant::GZIP => r#gen::CompressionTypeVariant::Gzip,
            CompressionTypeVariant::BZIP2 => r#gen::CompressionTypeVariant::Bzip2,
            CompressionTypeVariant::XZ => r#gen::CompressionTypeVariant::Xz,
            CompressionTypeVariant::ZSTD => r#gen::CompressionTypeVariant::Zstd,
            CompressionTypeVariant::UNCOMPRESSED => r#gen::CompressionTypeVariant::Uncompressed,
        };
        Ok(variant as i32)
    }
}
