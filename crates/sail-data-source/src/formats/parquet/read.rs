// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, Fields, IntervalUnit, Schema, SchemaRef, TimeUnit, UnionFields,
    UnionMode,
};
use datafusion::catalog::Session;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::datasource::physical_plan::parquet::metadata::{
    DFParquetMetadata, ordering_from_parquet_metadata,
};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::parquet::arrow::arrow_reader::ArrowReaderMetadata;
use datafusion::parquet::arrow::parquet_to_arrow_schema;
use datafusion::parquet::basic::{
    ConvertedType, LogicalType, TimeUnit as ParquetTimeUnit, Type as PhysicalType,
};
use datafusion::parquet::file::metadata::{FileMetaData, PageIndexPolicy, ParquetMetaData};
use datafusion::parquet::schema::types::{ColumnDescPtr, ColumnDescriptor};
use datafusion_common::config::TableParquetOptions;
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::stats::Precision;
use datafusion_common::{
    ColumnStatistics, DataFusionError, Result, internal_datafusion_err, plan_err,
};
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use futures::{StreamExt, TryStreamExt};
use object_store::{ObjectMeta, ObjectStore};
use sail_cache::scope::{
    ScopedParquetFileReaderFactory, ScopedParquetMetadataFetcher, fetch_scoped_parquet_metadata,
};
use sail_common::geoarrow::extension::{GeoArrowEdges, GeoArrowWkbType};
use sail_common::spec::{self, SAIL_SPARK_INTERVAL_METADATA_KEY};
use sail_common_datafusion::data_type::DataTypeResolver;
use sail_common_datafusion::metadata::{
    SPARK_TIME_PRECISION_METADATA_KEY, field_time_precision, field_with_time_precision,
    time_data_type_for_precision, type_metadata, widest_interval_metadata,
};
use sail_common_datafusion::min_max::min_max_agg::float_file_statistics_bounds;
use sail_common_datafusion::parquet_schema::{
    SAIL_PARQUET_STORAGE_METADATA_KEY, is_parquet_integer_target, normalize_parquet_field,
    parquet_integer_cast_wraps, parquet_temporal_storage_cast, validate_parquet_field,
};
use sail_common_datafusion::scan::{
    ParquetMetadataFetcher, load_parquet_scan_metadata_with_validation, with_parquet_options,
};
use sail_common_datafusion::schema::nullable_query_field;
use sail_common_datafusion::schema_evolution::{
    SchemaEvolutionCastMode, SchemaEvolutionPhysicalExprAdapterFactoryWithMatching,
    StructFieldMatching, find_matching_struct_field,
};
use sail_common_datafusion::session::config::SessionConfigService;
use sail_common_datafusion::uuid::is_uuid_field;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_common_spark::data_type::JsonDataType;

use crate::listing::source::{ListingFileMeta, ListingFileSample, ListingScanInput, ReadFormat};
use crate::listing::utils::{SchemaSampling, parquet_path_sort_key};
use crate::options::r#gen::ParquetReadOptions;

#[derive(Debug, Clone)]
pub struct ParquetReadFormat {
    pub(super) options: ParquetReadOptions,
    pub(super) matching: StructFieldMatching,
    pub(super) duration_hints: DurationHints,
}

/// Planning-only bounds for the decoded payloads of projected, top-level
/// string and binary columns, in footer row-group order for each logical field.
#[derive(Debug)]
pub struct ParquetPayloadSizes {
    pub rows: usize,
    pub bytes: HashMap<String, Box<[usize]>>,
}

impl ParquetPayloadSizes {
    /// Reuse the footer already loaded for row-group planning. Table scans
    /// must use the same column mapping as their schema evolution adapter.
    pub fn collector(
        schema: &Schema,
        projection: Option<&[usize]>,
        matching: StructFieldMatching,
    ) -> impl Fn(&mut PartitionedFile, &ParquetMetaData) -> Result<()> + use<> {
        let fields = projected_file_fields(schema, projection);
        let fields = fields
            .iter()
            .filter(|field| field.data_type().is_string() || field.data_type().is_binary())
            .cloned()
            .collect::<Vec<_>>();
        move |file, footer| {
            if fields.is_empty() {
                return Ok(());
            }
            let metadata = footer.file_metadata();
            // Optional planning statistics must not turn schema adaptation
            // of an unrelated column into a new read requirement.
            let Ok(physical) =
                parquet_to_arrow_schema(metadata.schema_descr(), metadata.key_value_metadata())
            else {
                return Ok(());
            };
            let matched = fields.iter().filter_map(|field| {
                let (root, actual) =
                    find_matching_struct_field(physical.fields(), field, matching).ok()??;
                Some((field.as_ref(), root, actual.as_ref()))
            });
            Self::attach(file, footer, matched);
            Ok(())
        }
    }

    fn attach<'a>(
        file: &mut PartitionedFile,
        footer: &ParquetMetaData,
        fields: impl IntoIterator<Item = (&'a Field, usize, &'a Field)>,
    ) {
        let mut bytes = HashMap::new();
        for (field, root, actual) in fields {
            if (actual.data_type().is_string() || actual.data_type().is_binary())
                && let Some(size) = payload_bytes(footer, root)
            {
                bytes.insert(field.name().clone(), size);
            }
        }
        if !bytes.is_empty()
            && let Ok(rows) = usize::try_from(footer.file_metadata().num_rows())
        {
            file.extensions.insert(Self { rows, bytes });
        }
    }
}

fn projected_file_fields(schema: &Schema, projection: Option<&[usize]>) -> Fields {
    match projection {
        Some(indices) => indices
            .iter()
            .filter_map(|&i| schema.fields().get(i).cloned())
            .collect(),
        None => schema.fields().clone(),
    }
}

fn payload_bytes(footer: &ParquetMetaData, root: usize) -> Option<Box<[usize]>> {
    let schema = footer.file_metadata().schema_descr();
    let index = (0..schema.num_columns()).find(|&i| schema.get_column_root_idx(i) == root)?;
    let column = schema.column(index);
    if column.physical_type() != PhysicalType::BYTE_ARRAY || column.path().parts().len() != 1 {
        return None;
    }
    footer
        .row_groups()
        .iter()
        .map(|group| {
            let chunk = group.columns().get(index)?;
            let bytes = match chunk.unencoded_byte_array_data_bytes() {
                Some(bytes) => usize::try_from(bytes).ok()?,
                // Old writers may omit the decoded size. A dictionary entry can
                // occur in every row, so a chunk's uncompressed size alone is
                // only a bound on one value, not on the decoded column.
                None => usize::try_from(chunk.uncompressed_size())
                    .ok()?
                    .checked_mul(usize::try_from(group.num_rows()).ok()?)?,
            };
            Some(bytes)
        })
        .collect()
}

fn fail_for_encryption_factory(options: &TableParquetOptions) -> Result<()> {
    if let Some(x) = &options.crypto.factory_id {
        Err(DataFusionError::Configuration(format!(
            "Parquet encryption factory ID is set to '{x}' but parquet encryption is unsupported"
        )))
    } else {
        Ok(())
    }
}

fn dictionary_value_type(data_type: &DataType) -> &DataType {
    match data_type {
        DataType::Dictionary(_, value) => value.as_ref(),
        other => other,
    }
}

fn int96_read_type(options: &TableParquetOptions) -> Option<DataType> {
    options.global.coerce_int96.map(|unit| {
        DataType::Timestamp(
            unit.into(),
            options
                .global
                .coerce_int96_tz
                .as_ref()
                .map(|tz| Arc::from(tz.as_str())),
        )
    })
}

// Wrapping integer casts and reading decimal storage as bytes or text can change value order.
fn parquet_bounds_incompatible(source: &DataType, target: &DataType) -> bool {
    let source = dictionary_value_type(source);
    parquet_integer_cast_wraps(source, target)
        || (source.is_decimal()
            && (is_parquet_integer_target(target) || target.is_binary() || target.is_string()))
}

/// Spark day-time intervals use Arrow duration[us] over unannotated Parquet INT64.
#[derive(Debug, Clone, Copy)]
pub(super) enum DurationHints {
    /// Ordinary Sail reads also recognize unqualified Arrow intervals.
    All,
    /// Spark-style schema inference recognizes intervals written with a Sail qualifier.
    Qualified,
    /// Physical scans use integer storage for both BIGINT and interval projections.
    Storage,
}

/// Arrow can carry temporal types only as embedded hints on ordinary integer leaves.
fn hinted_integer_type(field: &Field, durations: DurationHints) -> bool {
    match dictionary_value_type(field.data_type()) {
        DataType::Duration(TimeUnit::Microsecond) => match durations {
            DurationHints::All => false,
            DurationHints::Qualified => !field
                .metadata()
                .contains_key(SAIL_SPARK_INTERVAL_METADATA_KEY),
            DurationHints::Storage => true,
        },
        ty => matches!(
            ty,
            DataType::Timestamp(_, _)
                | DataType::Date64
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Duration(_)
        ),
    }
}

fn unannotated_integer(column: &ColumnDescriptor) -> Option<DataType> {
    if column.logical_type_ref().is_some() || column.converted_type() != ConvertedType::NONE {
        return None;
    }
    match column.physical_type() {
        PhysicalType::INT32 => Some(DataType::Int32),
        PhysicalType::INT64 => Some(DataType::Int64),
        _ => None,
    }
}

fn is_nanos_timestamp(column: &ColumnDescriptor) -> bool {
    matches!(column.logical_type_ref(), Some(LogicalType::Timestamp(ts)) if ts.unit == ParquetTimeUnit::NANOS)
}

/// Arrow lists and maps may rename or elide Parquet group wrappers. Both schemas
/// retain the same depth-first leaf order, so each leaf consumes one descriptor.
#[derive(Clone, Copy)]
struct ParquetReadSchema<'a> {
    durations: DurationHints,
    int96_type: Option<&'a DataType>,
    matching: StructFieldMatching,
    /// Set during logical schema inference. Physical scans retain the original bytes.
    binary_as_string: Option<bool>,
}

impl ParquetReadSchema<'_> {
    fn inferred_byte_array_type(&self, column: &ColumnDescriptor) -> Option<DataType> {
        let binary_as_string = self.binary_as_string?;
        if column.physical_type() != PhysicalType::BYTE_ARRAY {
            return None;
        }
        match (column.logical_type_ref(), column.converted_type()) {
            (Some(LogicalType::String | LogicalType::Enum | LogicalType::Json), _)
            | (None, ConvertedType::UTF8 | ConvertedType::ENUM | ConvertedType::JSON) => {
                Some(DataType::Utf8)
            }
            (None, ConvertedType::NONE) if binary_as_string => Some(DataType::Utf8),
            (Some(LogicalType::Bson), _) | (None, ConvertedType::BSON | ConvertedType::NONE) => {
                Some(DataType::Binary)
            }
            _ => None,
        }
    }

    fn reconcile_field<'a>(
        &self,
        field: &Arc<Field>,
        columns: &mut impl Iterator<Item = &'a ColumnDescPtr>,
        requested: Option<&Field>,
        map_entry: bool,
    ) -> Result<Arc<Field>> {
        let data_type = dictionary_value_type(field.data_type());
        let target = requested.map(Field::data_type);
        let item = match target {
            Some(
                DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _),
            ) => Some(item.as_ref()),
            _ => None,
        };
        let ty = match data_type {
            DataType::Struct(fields) => {
                // VARIANT encodes its own values in unannotated binary leaves.
                let children_options = Self {
                    binary_as_string: self
                        .binary_as_string
                        .filter(|_| !is_variant_storage_field(field)),
                    ..*self
                };
                let children = fields
                    .iter()
                    .enumerate()
                    .map(|(i, child)| {
                        let requested = match target {
                            Some(DataType::Struct(fields)) if map_entry => fields.get(i),
                            Some(DataType::Struct(fields)) => {
                                find_matching_struct_field(fields, child, self.matching)
                                    .ok()
                                    .flatten()
                                    .map(|(_, field)| field)
                            }
                            _ => None,
                        };
                        children_options.reconcile_field(
                            child,
                            columns,
                            requested.map(AsRef::as_ref),
                            false,
                        )
                    })
                    .collect::<Result<Fields>>()?;
                DataType::Struct(children)
            }
            DataType::List(field) | DataType::ListView(field) => {
                DataType::List(self.reconcile_field(field, columns, item, false)?)
            }
            DataType::LargeList(field) | DataType::LargeListView(field) => {
                DataType::LargeList(self.reconcile_field(field, columns, item, false)?)
            }
            DataType::FixedSizeList(field, size) => {
                DataType::FixedSizeList(self.reconcile_field(field, columns, item, false)?, *size)
            }
            DataType::Map(entries, sorted) => {
                let requested = match target {
                    Some(DataType::Map(entries, _)) => Some(entries.as_ref()),
                    _ => None,
                };
                DataType::Map(
                    self.reconcile_field(entries, columns, requested, true)?,
                    *sorted,
                )
            }
            _ => {
                let column = columns.next().ok_or_else(|| {
                    internal_datafusion_err!(
                        "Missing Parquet descriptor for Arrow field {}",
                        field.name()
                    )
                })?;
                let physical = column.physical_type();
                let raw_decimal = physical == PhysicalType::BYTE_ARRAY
                    && data_type.is_decimal()
                    && target.is_some_and(|ty| ty.is_binary() || ty.is_string());
                let ty = match data_type {
                    _ if raw_decimal => Some(DataType::Binary),
                    DataType::Timestamp(_, None) if physical == PhysicalType::INT96 => {
                        self.int96_type.cloned()
                    }
                    DataType::Timestamp(_, zone) if is_nanos_timestamp(column) => {
                        Some(DataType::Timestamp(TimeUnit::Nanosecond, zone.clone()))
                    }
                    DataType::Date64
                        if matches!(self.durations, DurationHints::Storage)
                            && physical == PhysicalType::INT32 =>
                    {
                        Some(DataType::Date32)
                    }
                    _ if hinted_integer_type(field, self.durations) => unannotated_integer(column),
                    _ => self.inferred_byte_array_type(column),
                };
                let storage = if raw_decimal {
                    Some("BYTE_ARRAY".to_owned())
                } else if target.is_some_and(|ty| {
                    is_parquet_integer_target(ty)
                        || ty.is_binary()
                        || matches!(ty, DataType::Timestamp(..))
                }) && (data_type.is_decimal()
                    || matches!(data_type, DataType::Timestamp(..) | DataType::Null))
                {
                    match physical {
                        PhysicalType::INT32 | PhysicalType::INT64 => Some(physical.to_string()),
                        PhysicalType::FIXED_LEN_BYTE_ARRAY if data_type.is_decimal() => {
                            Some(column.type_length().to_string())
                        }
                        _ => None,
                    }
                } else {
                    None
                };
                if ty.is_none()
                    && storage.is_none()
                    && !field
                        .metadata()
                        .contains_key(SAIL_PARQUET_STORAGE_METADATA_KEY)
                {
                    return Ok(Arc::clone(field));
                }
                let mut field = field
                    .as_ref()
                    .clone()
                    .with_data_type(ty.unwrap_or_else(|| data_type.clone()));
                // Only the footer can supply a storage hint, including when the file embeds Arrow metadata.
                match storage {
                    Some(storage) => {
                        field
                            .metadata_mut()
                            .insert(SAIL_PARQUET_STORAGE_METADATA_KEY.to_owned(), storage);
                    }
                    None => {
                        field
                            .metadata_mut()
                            .remove(SAIL_PARQUET_STORAGE_METADATA_KEY);
                    }
                }
                return Ok(Arc::new(field));
            }
        };
        Ok(Arc::new(field.as_ref().clone().with_data_type(ty)))
    }
}

fn reconciled_read_schema(
    metadata: &FileMetaData,
    schema: &Schema,
    durations: DurationHints,
    int96_type: Option<&DataType>,
    binary_as_string: Option<bool>,
    projection: Option<(&Fields, StructFieldMatching)>,
) -> Result<Option<Schema>> {
    let mut columns = metadata.schema_descr().columns().iter();
    let options = ParquetReadSchema {
        durations,
        int96_type,
        matching: projection.map(|(_, matching)| matching).unwrap_or_default(),
        binary_as_string,
    };
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            let requested = projection.and_then(|(fields, matching)| {
                find_matching_struct_field(fields, field, matching)
                    .ok()
                    .flatten()
                    .map(|(_, f)| f.as_ref())
            });
            options.reconcile_field(field, &mut columns, requested, false)
        })
        .collect::<Result<Fields>>()?;
    Ok((fields != schema.fields)
        .then(|| Schema::new_with_metadata(fields, schema.metadata.clone())))
}

/// Infer the logical Arrow schema of a single Parquet file using Sail's standard
/// physical-type reconciliation (INT96, embedded Arrow hints, byte arrays) and
/// Spark footer metadata (`org.apache.spark.sql.parquet.row.metadata`), while
/// dropping file-specific schema-level metadata so multiple files can be merged.
pub fn infer_parquet_file_schema(
    arrow_metadata: &ArrowReaderMetadata,
    session_timezone: &str,
) -> Result<SchemaRef> {
    let int96_type = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let mut schema = reconciled_read_schema(
        arrow_metadata.metadata().file_metadata(),
        arrow_metadata.schema().as_ref(),
        DurationHints::Qualified,
        Some(&int96_type),
        Some(false),
        None,
    )?
    .unwrap_or_else(|| arrow_metadata.schema().as_ref().clone());
    let resolver = DataTypeResolver {
        session_timezone: Arc::from(session_timezone),
        default_timestamp_ltz: true,
        use_large_var_types: false,
    };
    let spark_fields = schema
        .metadata
        .remove("org.apache.spark.sql.parquet.row.metadata")
        .and_then(|raw| spark_footer_fields(&raw, &resolver));
    let fields = spark_fields
        .as_ref()
        .unwrap_or(&schema.fields)
        .iter()
        .map(|field| normalize_parquet_field(field, None))
        .collect::<Fields>();
    Ok(Arc::new(Schema::new(fields)))
}

fn parquet_file_schema(
    metadata: &FileMetaData,
    int96_type: Option<&DataType>,
    durations: DurationHints,
    binary_as_string: Option<bool>,
) -> Result<Schema> {
    let schema = parquet_to_arrow_schema(metadata.schema_descr(), metadata.key_value_metadata())?;
    Ok(reconciled_read_schema(
        metadata,
        &schema,
        durations,
        int96_type,
        binary_as_string,
        None,
    )?
    .unwrap_or(schema))
}

/// Spark writes its logical schema into the footer, including types such as intervals
/// whose physical Parquet representation is indistinguishable from integer data.
fn spark_footer_fields(schema: &str, resolver: &DataTypeResolver) -> Option<Fields> {
    let json_type = serde_json::from_str::<JsonDataType>(schema).ok()?;
    let spec::DataType::Struct { fields } = spec::DataType::try_from(json_type).ok()? else {
        return None;
    };
    resolver.resolve_fields(&fields).ok()
}

#[async_trait::async_trait]
impl ReadFormat for ParquetReadFormat {
    fn configure_schema_inference(
        &mut self,
        ctx: &dyn Session,
        hadoop_paths: bool,
        case_sensitive: bool,
    ) -> Result<SchemaSampling> {
        self.matching = if !case_sensitive {
            StructFieldMatching::CaseInsensitiveName
        } else {
            StructFieldMatching::Name
        };
        self.duration_hints = if hadoop_paths || self.options.merge_schema.is_some() {
            DurationHints::Qualified
        } else {
            DurationHints::All
        };
        match self.options.merge_schema {
            None if hadoop_paths => return Ok(SchemaSampling::SingleParquet),
            None => return Ok(SchemaSampling::SampleParquet),
            Some(false) => return Ok(SchemaSampling::SingleParquet),
            Some(true) => {}
        }
        let key = "spark.sql.parquet.respectSummaryFiles";
        let summaries_only = ctx
            .config()
            .get_extension::<SessionConfigService>()
            .map(|service| service.get_option(key))
            .transpose()?
            .flatten()
            .is_some_and(|value| value.eq_ignore_ascii_case("true"));
        Ok(SchemaSampling::MergeParquet { summaries_only })
    }

    fn statistics_field_matching(&self) -> StructFieldMatching {
        self.matching
    }

    async fn infer_compression(
        &self,
        _ctx: &dyn Session,
        _files: &[ListingFileSample<'_>],
    ) -> Result<CompressionTypeVariant> {
        Ok(CompressionTypeVariant::UNCOMPRESSED)
    }

    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/eae7bf4fa1c037c0a065d1f36d0669f5bb97a9cf/datafusion/datasource-parquet/src/file_format.rs
    async fn infer_schema(
        &self,
        ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
        _compression: CompressionTypeVariant,
    ) -> Result<SchemaRef> {
        let options = self.options.clone().into_table_options()?;
        fail_for_encryption_factory(&options)?;

        let int96_type = int96_read_type(&options);

        let metadata_cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
        let metadata_size_hint = options.global.metadata_size_hint;
        let metadata_fetch_concurrency: usize =
            ctx.config_options().execution.meta_fetch_concurrency.into();

        let objects = files.iter().flat_map(|group| {
            let metadata_fetcher = ScopedParquetMetadataFetcher::new(
                &group.url.object_store(),
                ctx,
                Arc::clone(&metadata_cache),
            );
            group
                .objects
                .iter()
                .map(move |object| (group.url, &group.store, metadata_fetcher.clone(), object))
        });

        let int96_type = int96_type.as_ref();
        let mut schemas: Vec<_> = futures::stream::iter(objects)
            .map(|(url, store, metadata_fetcher, object)| async move {
                let metadata = metadata_fetcher
                    .fetch_metadata(
                        store,
                        object,
                        metadata_size_hint,
                        Some(PageIndexPolicy::Skip),
                    )
                    .await?;
                let schema = parquet_file_schema(
                    metadata.file_metadata(),
                    int96_type,
                    self.duration_hints,
                    Some(options.global.binary_as_string),
                )?;
                Ok::<_, DataFusionError>(((url, &object.location), schema))
            })
            .boxed() // Workaround for https://github.com/rust-lang/rust/issues/64552
            // fetch schemas concurrently
            .buffer_unordered(metadata_fetch_concurrency)
            .try_collect()
            .await?;

        // Ensure deterministic ordering for stable schema inference.
        // Spark merges data schemas first, followed by metadata and common metadata.
        let order = |path: &object_store::path::Path| match path.filename() {
            Some("_common_metadata") => 2,
            Some("_metadata") => 1,
            _ => 0,
        };
        schemas.sort_unstable_by(|((left_url, a), _), ((right_url, b), _)| {
            order(a).cmp(&order(b)).then_with(|| {
                parquet_path_sort_key(left_url, a).cmp(parquet_path_sort_key(right_url, b))
            })
        });

        let session_timezone = ctx
            .config_options()
            .execution
            .time_zone
            .as_ref()
            .map(|tz| tz.as_str())
            .unwrap_or("UTC");
        let merge_schema = self.options.merge_schema == Some(true);
        // Spark merges adjusted-to-UTC timestamps in the session timezone regardless of the
        // timezone labels in the embedded Arrow schema. Legacy sampling only retags fields
        // that participate in millisecond widening.
        let merge_timezone = merge_schema.then_some(session_timezone);
        if !merge_schema {
            normalize_widened_timestamp_timezones(&mut schemas, session_timezone);
        }
        let resolver = DataTypeResolver {
            session_timezone: Arc::from(session_timezone),
            default_timestamp_ltz: true,
            use_large_var_types: false,
        };
        let mut schemas = schemas
            .into_iter()
            .map(|(_, mut schema)| {
                let spark_fields = schema
                    .metadata
                    .remove("org.apache.spark.sql.parquet.row.metadata")
                    .and_then(|raw| spark_footer_fields(&raw, &resolver));
                schema.fields = spark_fields
                    .as_ref()
                    .unwrap_or(&schema.fields)
                    .iter()
                    .map(|field| normalize_parquet_field(field, merge_timezone))
                    .collect();
                if options.global.skip_metadata {
                    clear_metadata(schema)
                } else {
                    schema
                }
            })
            .collect::<Vec<_>>();
        let merged = if merge_schema {
            merge_parquet_schemas(schemas.into_iter(), self.matching)?
        } else {
            normalize_widened_time_precisions(&mut schemas);
            Schema::try_merge(schemas)?
        };

        let merged = if options.global.schema_force_view_types {
            datafusion::datasource::file_format::parquet::transform_schema_to_view(&merged)
        } else {
            merged
        };

        let fields = merged
            .fields()
            .iter()
            .map(|field| nullable_query_field(field))
            .collect::<Vec<_>>();
        Ok(Arc::new(Schema::new_with_metadata(fields, merged.metadata)))
    }
    // SPDX-SnippetEnd

    async fn infer_file_meta(
        &self,
        ctx: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        object_store_url: &ObjectStoreUrl,
        object: &ObjectMeta,
        file_schema: SchemaRef,
        _compression: CompressionTypeVariant,
    ) -> Result<ListingFileMeta> {
        let options = self.options.clone().into_table_options()?;
        let metadata_cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
        let metadata = fetch_scoped_parquet_metadata(
            store.as_ref(),
            object_store_url,
            ctx,
            metadata_cache.as_ref(),
            object,
            options.global.metadata_size_hint,
            Some(PageIndexPolicy::Skip),
            None,
        )
        .await?;
        // Read integer statistics with their physical signedness before converting
        // bounds to the scan type. UINT32 and UINT64 can exceed the signed range.
        let file_metadata = metadata.file_metadata();
        let physical = parquet_file_schema(file_metadata, None, DurationHints::Storage, None)?;
        let mut ambiguous_indices = Vec::new();
        let fields = file_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                Ok(
                    match find_matching_struct_field(physical.fields(), field, self.matching) {
                        Ok(Some((_, source)))
                            if source.data_type().is_unsigned_integer()
                                || parquet_bounds_incompatible(
                                    source.data_type(),
                                    field.data_type(),
                                )
                                || parquet_temporal_storage_cast(
                                    source.data_type(),
                                    field.data_type(),
                                )
                                .is_some() =>
                        {
                            Arc::clone(source)
                        }
                        Ok(Some((_, source))) if source.name() != field.name() => {
                            Arc::new(field.as_ref().clone().with_name(source.name()))
                        }
                        Ok(_) => Arc::clone(field),
                        Err(_) if self.matching == StructFieldMatching::CaseInsensitiveName => {
                            ambiguous_indices.push(index);
                            Arc::clone(field)
                        }
                        Err(error) => return Err(error),
                    },
                )
            })
            .collect::<Result<Fields>>()?;
        let stats_schema = Arc::new(Schema::new(fields));
        let mut statistics =
            DFParquetMetadata::statistics_from_parquet_metadata(&metadata, &stats_schema)?;
        let num_rows = match statistics.num_rows {
            Precision::Exact(num_rows) => Some(num_rows),
            _ => None,
        };
        for ((field, source), column) in file_schema
            .fields()
            .iter()
            .zip(stats_schema.fields())
            .zip(statistics.column_statistics.iter_mut())
        {
            if parquet_bounds_incompatible(source.data_type(), field.data_type()) {
                *column = ColumnStatistics::new_unknown().with_null_count(column.null_count);
            } else if let Some(storage) =
                parquet_temporal_storage_cast(source.data_type(), field.data_type())
            {
                let from = dictionary_value_type(source.data_type());
                if parquet_integer_cast_wraps(from, &storage)
                    || parquet_integer_cast_wraps(&storage, field.data_type())
                {
                    *column = ColumnStatistics::new_unknown().with_null_count(column.null_count);
                } else {
                    let convert = |bound: &Precision<datafusion_common::ScalarValue>| {
                        bound
                            .cast_to(from)?
                            .cast_to(&storage)?
                            .cast_to(field.data_type())
                    };
                    column.min_value = convert(&column.min_value).unwrap_or(Precision::Absent);
                    column.max_value = convert(&column.max_value).unwrap_or(Precision::Absent);
                }
            } else if source.data_type().is_unsigned_integer()
                && source.data_type() != field.data_type()
            {
                let mut converted =
                    ColumnStatistics::new_unknown().with_null_count(column.null_count);
                if field.data_type().is_numeric() {
                    converted.min_value = column
                        .min_value
                        .cast_to(field.data_type())
                        .unwrap_or(Precision::Absent);
                    converted.max_value = column
                        .max_value
                        .cast_to(field.data_type())
                        .unwrap_or(Precision::Absent);
                }
                *column = converted;
            }
            // TODO: Row-group and page pruning still use the float maximum, which leaves out NaN.
            if field.data_type().is_floating() {
                let non_null_count = match (num_rows, &column.null_count) {
                    (Some(num_rows), Precision::Exact(null_count)) => {
                        num_rows.checked_sub(*null_count)
                    }
                    _ => None,
                };
                (column.min_value, column.max_value) = float_file_statistics_bounds(
                    std::mem::take(&mut column.min_value),
                    std::mem::take(&mut column.max_value),
                    non_null_count,
                );
            }
            if sail_common_datafusion::time_truncate::field_needs_time_truncation(None, field) {
                let truncate_bound = |bound: &Precision<datafusion_common::ScalarValue>| {
                    let convert = |value: &datafusion_common::ScalarValue| -> Result<datafusion_common::ScalarValue> {
                        if value.is_null() {
                            return Ok(value.clone());
                        }
                        let array = value.to_array_of_size(1)?;
                        let truncated =
                            sail_common_datafusion::time_truncate::truncate_array_time_to_field(
                                &array, field,
                            )?;
                        datafusion_common::ScalarValue::try_from_array(truncated.as_ref(), 0)
                    };
                    match bound {
                        Precision::Exact(v) => convert(v).map(Precision::Exact),
                        Precision::Inexact(v) => convert(v).map(Precision::Inexact),
                        Precision::Absent => Ok(Precision::Absent),
                    }
                };
                column.min_value = truncate_bound(&column.min_value).unwrap_or(Precision::Absent);
                column.max_value = truncate_bound(&column.max_value).unwrap_or(Precision::Absent);
            }
        }
        // Exact-name footer statistics cannot describe an ambiguous case-insensitive match.
        let ordering =
            if ambiguous_indices.is_empty() && file_schema.fields() == stats_schema.fields() {
                ordering_from_parquet_metadata(&metadata, &file_schema)?
            } else {
                None
            };
        for index in ambiguous_indices {
            statistics.column_statistics[index] = ColumnStatistics::new_unknown();
        }
        Ok(ListingFileMeta {
            statistics,
            ordering,
        })
    }

    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/eae7bf4fa1c037c0a065d1f36d0669f5bb97a9cf/datafusion/datasource-parquet/src/file_format.rs
    async fn scan(&self, ctx: &dyn Session, mut input: ListingScanInput) -> Result<FileScanConfig> {
        let options = self.options.clone().into_table_options()?;
        fail_for_encryption_factory(&options)?;

        let int96_type = int96_read_type(&options);

        // Partition columns have no physical field. Validate only projected file columns.
        let file_schema = input.schema.file_schema();
        let projected = projected_file_fields(file_schema, input.projection.as_deref());
        let metadata_size_hint = options.global.metadata_size_hint;
        let mut source = with_parquet_options(ParquetSource::new(input.schema), options);

        let metadata_cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
        let metadata_fetcher = ScopedParquetMetadataFetcher::new(
            &input.object_store_url,
            ctx,
            Arc::clone(&metadata_cache),
        );
        let store = ctx.runtime_env().object_store(&input.object_store_url)?;

        input.file_groups = load_parquet_scan_metadata_with_validation(
            input.file_groups,
            &store,
            &metadata_fetcher,
            metadata_size_hint,
            ctx.config_options().execution.meta_fetch_concurrency.into(),
            |file, footer| {
                let metadata = footer.file_metadata();
                // Physical projection pushdown selects nested leaves after this pass.
                // The expression adapter validates them once it has the final projection.
                if projected.is_empty() {
                    return Ok(());
                }
                let mut physical = parquet_to_arrow_schema(
                    metadata.schema_descr(),
                    metadata.key_value_metadata(),
                )?;
                if let Some(schema) = reconciled_read_schema(
                    metadata,
                    &physical,
                    DurationHints::Storage,
                    int96_type.as_ref(),
                    None,
                    Some((&projected, self.matching)),
                )? {
                    physical = schema;
                    file.arrow_schema = Some(Arc::new(physical.clone()));
                }
                let mut matched = Vec::new();
                for field in projected
                    .iter()
                    .filter(|field| !field.data_type().is_nested())
                {
                    if let Some((root, actual)) =
                        find_matching_struct_field(physical.fields(), field, self.matching)?
                    {
                        validate_parquet_field(field.name(), field, actual, self.matching)?;
                        if field.data_type().is_string() || field.data_type().is_binary() {
                            matched.push((field.as_ref(), root, actual.as_ref()));
                        }
                    }
                }
                ParquetPayloadSizes::attach(file, footer, matched);
                Ok(())
            },
        )
        .await?;
        let cached_parquet_read_factory = Arc::new(super::ListingParquetReaderFactory(Arc::new(
            ScopedParquetFileReaderFactory::new(
                store,
                &input.object_store_url,
                ctx,
                metadata_cache,
            ),
        )));
        source = source.with_parquet_file_reader_factory(cached_parquet_read_factory);

        let config = FileScanConfigBuilder::new(input.object_store_url, Arc::new(source))
            .with_file_groups(input.file_groups)
            .with_constraints(input.constraints)
            .with_statistics(input.statistics)
            .with_expr_adapter(Some(Arc::new(
                SchemaEvolutionPhysicalExprAdapterFactoryWithMatching::with_cast_mode(
                    self.matching,
                    SchemaEvolutionCastMode::Parquet,
                ),
            )))
            .with_projection_indices(input.projection)?
            .with_limit(input.limit)
            .with_output_ordering(input.output_ordering)
            .with_preserve_order(input.preserve_order)
            .with_output_partitioning(input.output_partitioning)
            .build();

        Ok(config)
    }
    // SPDX-SnippetEnd

    fn path_glob_filter(&self) -> Option<&str> {
        self.options.path_glob_filter.as_deref()
    }
}

/// Spark merges corresponding struct fields in first-file order and widens decimal
/// precision when the scales agree. Lists and maps merge their child types recursively.
fn merge_parquet_schemas(
    mut schemas: impl Iterator<Item = Schema>,
    matching: StructFieldMatching,
) -> Result<Schema> {
    let Some(first) = schemas.next() else {
        return Ok(Schema::empty());
    };
    let mut merged = first.fields.clone();
    for schema in schemas {
        if merged != schema.fields {
            merged = merge_parquet_fields(&merged, &schema.fields, matching)?;
        }
    }
    Ok(Schema::new_with_metadata(merged, first.metadata))
}

fn merge_parquet_fields(
    left: &Fields,
    right: &Fields,
    matching: StructFieldMatching,
) -> Result<Fields> {
    let mut fields = Vec::new();
    let mut used = vec![false; right.len()];
    for field in left {
        fields.push(match find_matching_struct_field(right, field, matching)? {
            Some((i, other)) => {
                used[i] = true;
                merge_parquet_field(field, other, matching)?
            }
            None => Arc::new(field.as_ref().clone().with_nullable(true)),
        });
    }
    fields.extend(
        right
            .iter()
            .zip(used)
            .filter(|(_, used)| !used)
            .map(|(field, _)| Arc::new(field.as_ref().clone().with_nullable(true))),
    );
    Ok(fields.into())
}

/// Spark merges these logical types as units even when their Arrow storage is a struct.
#[derive(PartialEq, Eq)]
enum SparkParquetLogicalType {
    Udt(Option<String>),
    Geo(Option<GeoArrowEdges>, Option<String>),
    Variant,
    Uuid,
}

fn spark_parquet_logical_type(field: &Field) -> Result<Option<SparkParquetLogicalType>> {
    let ty = if let Some(raw) = field.metadata().get(spec::SAIL_SPARK_UDT_METADATA_KEY) {
        let udt: spec::SparkUdtMetadata = serde_json::from_str(raw).map_err(|error| {
            DataFusionError::Plan(format!("Invalid Spark UDT metadata: {error}"))
        })?;
        // Spark compares JVM user classes. The footer identifies their UDT implementation.
        // All Python-only UDTs have a null JVM user class in Spark.
        SparkParquetLogicalType::Udt(udt.jvm_class)
    } else if field.extension_type_name() == Some(GeoArrowWkbType::NAME) {
        let geo = field.try_extension_type::<GeoArrowWkbType>()?.metadata;
        SparkParquetLogicalType::Geo(geo.edges, geo.crs.map(|crs| crs.authority_code()))
    } else if is_variant_storage_field(field) {
        SparkParquetLogicalType::Variant
    } else if is_uuid_field(field) {
        SparkParquetLogicalType::Uuid
    } else {
        return Ok(None);
    };
    Ok(Some(ty))
}

fn effective_ree_values_field(outer: &Field, values: &Field) -> Field {
    if values
        .metadata()
        .contains_key(SPARK_TIME_PRECISION_METADATA_KEY)
    {
        return values.clone();
    }
    if let Some(raw) = outer.metadata().get(SPARK_TIME_PRECISION_METADATA_KEY) {
        let mut meta = values.metadata().clone();
        meta.insert(SPARK_TIME_PRECISION_METADATA_KEY.to_owned(), raw.clone());
        return values.clone().with_metadata(meta);
    }
    values.clone()
}

fn merge_parquet_field(
    left: &Field,
    right: &Field,
    matching: StructFieldMatching,
) -> Result<Arc<Field>> {
    let left_type = spark_parquet_logical_type(left)?;
    let right_type = spark_parquet_logical_type(right)?;
    if left_type != right_type {
        return plan_err!(
            "Cannot merge Parquet column '{}' with incompatible Spark logical types",
            left.name()
        );
    }
    let nullable = left.is_nullable() || right.is_nullable();
    if left_type.is_some() {
        return Ok(Arc::new(left.clone().with_nullable(nullable)));
    }
    match (left.data_type(), right.data_type()) {
        (DataType::Dictionary(lk, lv), DataType::Dictionary(rk, rv)) => {
            let l_inner = left.clone().with_data_type(lv.as_ref().clone());
            let r_inner = right.clone().with_data_type(rv.as_ref().clone());
            let merged_inner = merge_parquet_field(&l_inner, &r_inner, matching)?;
            let ty = if lk == rk {
                DataType::Dictionary(lk.clone(), Box::new(merged_inner.data_type().clone()))
            } else {
                merged_inner.data_type().clone()
            };
            return Ok(Arc::new(
                merged_inner
                    .as_ref()
                    .clone()
                    .with_data_type(ty)
                    .with_nullable(nullable),
            ));
        }
        (DataType::Dictionary(_, lv), _) => {
            let l_inner = left.clone().with_data_type(lv.as_ref().clone());
            return merge_parquet_field(&l_inner, right, matching);
        }
        (_, DataType::Dictionary(_, rv)) => {
            let r_inner = right.clone().with_data_type(rv.as_ref().clone());
            return merge_parquet_field(left, &r_inner, matching);
        }
        (DataType::RunEndEncoded(l_re, l_val), DataType::RunEndEncoded(r_re, r_val)) => {
            let l_inner = effective_ree_values_field(left, l_val);
            let r_inner = effective_ree_values_field(right, r_val);
            let merged_val = merge_parquet_field(&l_inner, &r_inner, matching)?;
            if l_re.data_type() == r_re.data_type() {
                let mut out = left
                    .clone()
                    .with_data_type(DataType::RunEndEncoded(
                        Arc::clone(l_re),
                        Arc::clone(&merged_val),
                    ))
                    .with_nullable(nullable);
                if let Some(p) = field_time_precision(merged_val.as_ref())
                    && out
                        .metadata()
                        .contains_key(SPARK_TIME_PRECISION_METADATA_KEY)
                {
                    out = field_with_time_precision(out, p);
                }
                return Ok(Arc::new(out));
            }
            return Ok(Arc::new(
                merged_val
                    .as_ref()
                    .clone()
                    .with_name(left.name())
                    .with_nullable(nullable || merged_val.is_nullable()),
            ));
        }
        (DataType::RunEndEncoded(_, l_val), _) => {
            let l_inner = effective_ree_values_field(left, l_val)
                .with_name(left.name())
                .with_nullable(left.is_nullable() || l_val.is_nullable());
            return merge_parquet_field(&l_inner, right, matching);
        }
        (_, DataType::RunEndEncoded(_, r_val)) => {
            let r_inner = effective_ree_values_field(right, r_val)
                .with_name(right.name())
                .with_nullable(right.is_nullable() || r_val.is_nullable());
            return merge_parquet_field(left, &r_inner, matching);
        }
        _ => {}
    }
    let ty = match (left.data_type(), right.data_type()) {
        (a, b) if a == b => a.clone(),
        (DataType::Time32(_) | DataType::Time64(_), DataType::Time32(_) | DataType::Time64(_)) => {
            let lp = field_time_precision(left).unwrap_or(6);
            let rp = field_time_precision(right).unwrap_or(6);
            time_data_type_for_precision(lp.max(rp))
        }
        (DataType::Decimal128(a, s), DataType::Decimal128(b, t)) if s == t => {
            DataType::Decimal128(*a.max(b), *s)
        }
        (DataType::Struct(a), DataType::Struct(b)) => {
            DataType::Struct(merge_parquet_fields(a, b, matching)?)
        }
        (DataType::List(a), DataType::List(b)) => {
            DataType::List(merge_parquet_field(a, b, matching)?)
        }
        (DataType::LargeList(a), DataType::LargeList(b)) => {
            DataType::LargeList(merge_parquet_field(a, b, matching)?)
        }
        (DataType::FixedSizeList(a, sa), DataType::FixedSizeList(b, sb)) if sa == sb => {
            DataType::FixedSizeList(merge_parquet_field(a, b, matching)?, *sa)
        }
        (DataType::ListView(a), DataType::ListView(b)) => {
            DataType::ListView(merge_parquet_field(a, b, matching)?)
        }
        (DataType::LargeListView(a), DataType::LargeListView(b)) => {
            DataType::LargeListView(merge_parquet_field(a, b, matching)?)
        }
        (DataType::Map(a, sorted), DataType::Map(b, _)) => {
            DataType::Map(merge_parquet_field(a, b, matching)?, *sorted)
        }
        (DataType::Union(lf, lm), DataType::Union(rf, rm))
            if lm == rm
                && lf.len() == rf.len()
                && lf
                    .iter()
                    .zip(rf.iter())
                    .all(|((lid, _), (rid, _))| lid == rid) =>
        {
            let mut ids = Vec::with_capacity(lf.len());
            let mut children = Vec::with_capacity(lf.len());
            for ((id, l_child), (_, r_child)) in lf.iter().zip(rf.iter()) {
                ids.push(id);
                children.push(merge_parquet_field(l_child, r_child, matching)?);
            }
            DataType::Union(UnionFields::try_new(ids, children)?, *lm)
        }
        (a, b) => {
            return plan_err!(
                "Cannot merge Parquet column '{}' with types {a} and {b}",
                left.name()
            );
        }
    };
    let mut field = left.clone().with_data_type(ty).with_nullable(nullable);
    if let (Some(lp), Some(rp)) = (field_time_precision(left), field_time_precision(right)) {
        field = field_with_time_precision(field, lp.max(rp));
    }
    if matches!(
        field.data_type(),
        DataType::Duration(TimeUnit::Microsecond) | DataType::Interval(IntervalUnit::YearMonth)
    ) {
        // Arrow stores Spark interval bounds in field metadata.
        match widest_interval_metadata([(left, None), (right, None)])? {
            Some(qualifier) => {
                field
                    .metadata_mut()
                    .insert(SAIL_SPARK_INTERVAL_METADATA_KEY.to_owned(), qualifier);
            }
            None => {
                field
                    .metadata_mut()
                    .remove(SAIL_SPARK_INTERVAL_METADATA_KEY);
            }
        }
    }
    Ok(Arc::new(field))
}

/// Retags producer-specific Arrow timezone labels to the Spark session timezone on timestamp
/// fields that participate in the millisecond widening, so a directory mixing e.g.
/// `timestamp[ms, UTC]` and `timestamp[us, America/New_York]` merges instead of failing at
/// [`Schema::try_merge`].
///
/// Spark maps every timezone-aware (adjusted-to-UTC) timestamp to a single session-zoned
/// `TimestampType`, and Arrow defines relabeling one nonempty timezone to another as
/// metadata-only (the stored instants are identical), so the retag is lossless. A `None` timezone
/// (`TIMESTAMP_NTZ`) is preserved untouched so it stays distinct from the aware type. Only fields
/// that appear as timezone-aware milliseconds in at least one file are retagged; a
/// microsecond-only field keeps its producer label in legacy sampling mode.
fn normalize_widened_timestamp_timezones<K>(schemas: &mut [(K, Schema)], session_timezone: &str) {
    let widened_timestamp_fields = schemas
        .iter()
        .flat_map(|(_, schema)| schema.fields().iter())
        .filter_map(|field| match field.data_type() {
            DataType::Timestamp(TimeUnit::Millisecond, Some(_)) => Some(field.name().clone()),
            _ => None,
        })
        .collect::<Vec<_>>();

    for (_, schema) in schemas {
        let metadata = schema.metadata().clone();
        let fields = schema
            .fields()
            .iter()
            .map(|field| match field.data_type() {
                DataType::Timestamp(
                    unit @ (TimeUnit::Millisecond | TimeUnit::Microsecond),
                    Some(_),
                ) if widened_timestamp_fields.contains(field.name()) => field
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::Timestamp(*unit, Some(session_timezone.into()))),
                _ => field.as_ref().clone(),
            })
            .collect::<Vec<_>>();
        *schema = Schema::new_with_metadata(fields, metadata);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WidenedListKind {
    List,
    LargeList,
    FixedSizeList(i32),
    ListView,
    LargeListView,
}

impl WidenedListKind {
    fn from_data_type(dt: &DataType) -> Option<(Self, &FieldRef)> {
        match dt {
            DataType::List(child) => Some((Self::List, child)),
            DataType::LargeList(child) => Some((Self::LargeList, child)),
            DataType::FixedSizeList(child, size) => Some((Self::FixedSizeList(*size), child)),
            DataType::ListView(child) => Some((Self::ListView, child)),
            DataType::LargeListView(child) => Some((Self::LargeListView, child)),
            _ => None,
        }
    }

    fn wrap(self, child: FieldRef) -> DataType {
        match self {
            Self::List => DataType::List(child),
            Self::LargeList => DataType::LargeList(child),
            Self::FixedSizeList(size) => DataType::FixedSizeList(child, size),
            Self::ListView => DataType::ListView(child),
            Self::LargeListView => DataType::LargeListView(child),
        }
    }
}

enum WidenedTimeTree {
    Leaf(u8),
    List(WidenedListKind, Box<WidenedTimeTree>),
    Map(Box<WidenedTimeTree>, Box<WidenedTimeTree>),
    Struct(HashMap<String, WidenedTimeTree>),
    Union(UnionMode, Vec<(i8, WidenedTimeTree)>),
    Dictionary(DataType, Box<WidenedTimeTree>),
    RunEndEncoded(DataType, Box<WidenedTimeTree>),
    NonTime,
}

impl WidenedTimeTree {
    fn observe_fields(map: &mut HashMap<String, Self>, fields: &Fields) {
        for field in fields {
            match map.get_mut(field.name().as_str()) {
                Some(existing) => existing.observe(field.as_ref()),
                None => {
                    map.insert(field.name().clone(), Self::from_field(field.as_ref()));
                }
            }
        }
    }

    fn from_field(field: &Field) -> Self {
        if sail_common_datafusion::schema::is_opaque_storage_field(field) {
            return Self::NonTime;
        }
        if let DataType::Dictionary(k, v) = field.data_type() {
            let inner_field = field.clone().with_data_type(v.as_ref().clone());
            return Self::Dictionary(k.as_ref().clone(), Box::new(Self::from_field(&inner_field)));
        }
        if let DataType::RunEndEncoded(re, val) = field.data_type() {
            let inner_field = effective_ree_values_field(field, val);
            return Self::RunEndEncoded(
                re.data_type().clone(),
                Box::new(Self::from_field(&inner_field)),
            );
        }
        if let Some(p) = field_time_precision(field) {
            return Self::Leaf(p);
        }
        if let Some((kind, child)) = WidenedListKind::from_data_type(field.data_type()) {
            return Self::List(kind, Box::new(Self::from_field(child.as_ref())));
        }
        match field.data_type() {
            DataType::Map(entries, _) => {
                let DataType::Struct(kv) = entries.data_type() else {
                    return Self::NonTime;
                };
                let [k, v] = kv.as_ref() else {
                    return Self::NonTime;
                };
                Self::Map(
                    Box::new(Self::from_field(k.as_ref())),
                    Box::new(Self::from_field(v.as_ref())),
                )
            }
            DataType::Struct(fields) => {
                let mut map = HashMap::with_capacity(fields.len());
                Self::observe_fields(&mut map, fields);
                Self::Struct(map)
            }
            DataType::Union(union_fields, mode) => Self::Union(
                *mode,
                union_fields
                    .iter()
                    .map(|(id, f)| (id, Self::from_field(f.as_ref())))
                    .collect(),
            ),
            _ => Self::NonTime,
        }
    }

    fn observe(&mut self, field: &Field) {
        if sail_common_datafusion::schema::is_opaque_storage_field(field) {
            *self = Self::NonTime;
            return;
        }
        if let DataType::Dictionary(k, v) = field.data_type() {
            match self {
                Self::Dictionary(prev_k, inner) if prev_k == k.as_ref() => {
                    let inner_field = field.clone().with_data_type(v.as_ref().clone());
                    inner.observe(&inner_field);
                }
                _ => *self = Self::NonTime,
            }
            return;
        }
        if let DataType::RunEndEncoded(re, val) = field.data_type() {
            match self {
                Self::RunEndEncoded(prev_re, inner) if prev_re == re.data_type() => {
                    let inner_field = effective_ree_values_field(field, val);
                    inner.observe(&inner_field);
                }
                _ => *self = Self::NonTime,
            }
            return;
        }
        if let Some(p) = field_time_precision(field) {
            match self {
                Self::Leaf(prev) => *prev = (*prev).max(p),
                _ => *self = Self::NonTime,
            }
            return;
        }
        if let Some((kind, child)) = WidenedListKind::from_data_type(field.data_type()) {
            match self {
                Self::List(prev_kind, inner) if *prev_kind == kind => {
                    inner.observe(child.as_ref());
                }
                _ => *self = Self::NonTime,
            }
            return;
        }
        match (self, field.data_type()) {
            (Self::Map(kt, vt), DataType::Map(entries, _)) => {
                let DataType::Struct(kv) = entries.data_type() else {
                    kt.set_non_time();
                    vt.set_non_time();
                    return;
                };
                let [k, v] = kv.as_ref() else {
                    kt.set_non_time();
                    vt.set_non_time();
                    return;
                };
                kt.observe(k.as_ref());
                vt.observe(v.as_ref());
            }
            (Self::Struct(map), DataType::Struct(fields)) => {
                Self::observe_fields(map, fields);
            }
            (Self::Union(prev_mode, children), DataType::Union(union_fields, mode))
                if *prev_mode == *mode
                    && children.len() == union_fields.len()
                    && children
                        .iter()
                        .zip(union_fields.iter())
                        .all(|((id1, _), (id2, _))| *id1 == id2) =>
            {
                for ((_, tree), (_, child_field)) in children.iter_mut().zip(union_fields.iter()) {
                    tree.observe(child_field.as_ref());
                }
            }
            (other, _) => *other = Self::NonTime,
        }
    }

    fn set_non_time(&mut self) {
        *self = Self::NonTime;
    }

    fn has_time(&self) -> bool {
        match self {
            Self::Leaf(_) => true,
            Self::List(_, inner) | Self::Dictionary(_, inner) | Self::RunEndEncoded(_, inner) => {
                inner.has_time()
            }
            Self::Map(kt, vt) => kt.has_time() || vt.has_time(),
            Self::Struct(map) => map.values().any(Self::has_time),
            Self::Union(_, children) => children.iter().any(|(_, t)| t.has_time()),
            Self::NonTime => false,
        }
    }

    fn apply(&self, field: &FieldRef) -> FieldRef {
        if sail_common_datafusion::schema::is_opaque_storage_field(field.as_ref()) {
            return Arc::clone(field);
        }
        match self {
            Self::Leaf(max_p) => {
                if field_time_precision(field.as_ref()).is_some() {
                    let widened = field
                        .as_ref()
                        .clone()
                        .with_data_type(time_data_type_for_precision(*max_p));
                    Arc::new(field_with_time_precision(widened, *max_p))
                } else {
                    Arc::clone(field)
                }
            }
            Self::Dictionary(expected_k, inner) => match field.data_type() {
                DataType::Dictionary(k, v) if k.as_ref() == expected_k && inner.has_time() => {
                    let inner_field =
                        Arc::new(field.as_ref().clone().with_data_type((**v).clone()));
                    let applied = inner.apply(&inner_field);
                    Arc::new(
                        applied
                            .as_ref()
                            .clone()
                            .with_data_type(DataType::Dictionary(
                                k.clone(),
                                Box::new(applied.data_type().clone()),
                            )),
                    )
                }
                _ => Arc::clone(field),
            },
            Self::RunEndEncoded(expected_re, inner) => match field.data_type() {
                DataType::RunEndEncoded(re, val)
                    if re.data_type() == expected_re && inner.has_time() =>
                {
                    let inner_field = Arc::new(effective_ree_values_field(field, val));
                    let applied = inner.apply(&inner_field);
                    let mut out = field
                        .as_ref()
                        .clone()
                        .with_data_type(DataType::RunEndEncoded(
                            Arc::clone(re),
                            Arc::clone(&applied),
                        ));
                    if let Some(p) = field_time_precision(applied.as_ref())
                        && out
                            .metadata()
                            .contains_key(SPARK_TIME_PRECISION_METADATA_KEY)
                    {
                        out = field_with_time_precision(out, p);
                    }
                    Arc::new(out)
                }
                _ => Arc::clone(field),
            },
            Self::List(expected_kind, inner) => {
                if let Some((kind, child)) = WidenedListKind::from_data_type(field.data_type())
                    && kind == *expected_kind
                    && inner.has_time()
                {
                    Arc::new(
                        field
                            .as_ref()
                            .clone()
                            .with_data_type(kind.wrap(inner.apply(child))),
                    )
                } else {
                    Arc::clone(field)
                }
            }
            Self::Map(kt, vt) => match field.data_type() {
                DataType::Map(entries, sorted) if kt.has_time() || vt.has_time() => {
                    let DataType::Struct(kv) = entries.data_type() else {
                        return Arc::clone(field);
                    };
                    let [k, v] = kv.as_ref() else {
                        return Arc::clone(field);
                    };
                    let new_entries = entries
                        .as_ref()
                        .clone()
                        .with_data_type(DataType::Struct(vec![kt.apply(k), vt.apply(v)].into()));
                    Arc::new(
                        field
                            .as_ref()
                            .clone()
                            .with_data_type(DataType::Map(Arc::new(new_entries), *sorted)),
                    )
                }
                _ => Arc::clone(field),
            },
            Self::Struct(map) => match field.data_type() {
                DataType::Struct(fields) if self.has_time() => {
                    let new_fields: Fields = fields
                        .iter()
                        .map(|f| match map.get(f.name().as_str()) {
                            Some(child_tree) => child_tree.apply(f),
                            None => Arc::clone(f),
                        })
                        .collect();
                    Arc::new(
                        field
                            .as_ref()
                            .clone()
                            .with_data_type(DataType::Struct(new_fields)),
                    )
                }
                _ => Arc::clone(field),
            },
            Self::Union(expected_mode, children) => match field.data_type() {
                DataType::Union(union_fields, mode)
                    if mode == expected_mode
                        && children.len() == union_fields.len()
                        && children
                            .iter()
                            .zip(union_fields.iter())
                            .all(|((id1, _), (id2, _))| *id1 == id2)
                        && self.has_time() =>
                {
                    let (ids, new_fields): (Vec<i8>, Vec<FieldRef>) = children
                        .iter()
                        .zip(union_fields.iter())
                        .map(|((id, tree), (_, child_f))| (*id, tree.apply(child_f)))
                        .unzip();
                    match UnionFields::try_new(ids, new_fields) {
                        Ok(uf) => Arc::new(
                            field
                                .as_ref()
                                .clone()
                                .with_data_type(DataType::Union(uf, *mode)),
                        ),
                        Err(_) => Arc::clone(field),
                    }
                }
                _ => Arc::clone(field),
            },
            Self::NonTime => Arc::clone(field),
        }
    }
}

/// Widens compatible `TIME(p)` fields across sampled Parquet schemas before [`Schema::try_merge`].
/// Arrow's [`Field::try_merge`] unions field metadata maps, which would otherwise overwrite
/// `TIME(6)` / `TIME(9)` (empty metadata) with narrower `TIME(0..5)` / `TIME(7..8)` tags or fail
/// on distinct `"SPARK::time::precision"` values. Non-time type conflicts are left untouched so
/// [`Schema::try_merge`] reports its standard type-mismatch error.
fn normalize_widened_time_precisions(schemas: &mut [Schema]) {
    if schemas.len() <= 1 {
        return;
    }
    let mut root: HashMap<String, WidenedTimeTree> = HashMap::new();
    for schema in schemas.iter() {
        WidenedTimeTree::observe_fields(&mut root, schema.fields());
    }
    if !root.values().any(WidenedTimeTree::has_time) {
        return;
    }
    for schema in schemas.iter_mut() {
        let fields: Fields = schema
            .fields()
            .iter()
            .map(|field| match root.get(field.name().as_str()) {
                Some(tree) => tree.apply(field),
                None => Arc::clone(field),
            })
            .collect();
        schema.fields = fields;
    }
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/eae7bf4fa1c037c0a065d1f36d0669f5bb97a9cf/datafusion/datasource-parquet/src/file_format.rs
/// Clears all non-type metadata (schema level and field level, recursively) for a schema,
/// preserving [`sail_common_datafusion::metadata::TYPE_METADATA_KEYS`] and opaque storage layouts.
fn clear_metadata(schema: Schema) -> Schema {
    let fields = schema
        .fields()
        .iter()
        .map(|field| Arc::new(clear_field_metadata(field.as_ref())))
        .collect::<Fields>();
    Schema::new(fields)
}

fn clear_field_metadata(field: &Field) -> Field {
    let data_type = if sail_common_datafusion::schema::is_opaque_storage_field(field) {
        field.data_type().clone()
    } else {
        clear_data_type_metadata(field.data_type())
    };
    let metadata = type_metadata(&FieldMetadata::from(field)).to_hashmap();
    field
        .clone()
        .with_data_type(data_type)
        .with_metadata(metadata)
}

fn clear_data_type_metadata(data_type: &DataType) -> DataType {
    if sail_common_datafusion::variant::is_marked_variant_storage_type(data_type) {
        return data_type.clone();
    }
    match data_type {
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| Arc::new(clear_field_metadata(f.as_ref())))
                .collect(),
        ),
        DataType::List(item) => DataType::List(Arc::new(clear_field_metadata(item.as_ref()))),
        DataType::LargeList(item) => {
            DataType::LargeList(Arc::new(clear_field_metadata(item.as_ref())))
        }
        DataType::FixedSizeList(item, size) => {
            DataType::FixedSizeList(Arc::new(clear_field_metadata(item.as_ref())), *size)
        }
        DataType::ListView(item) => {
            DataType::ListView(Arc::new(clear_field_metadata(item.as_ref())))
        }
        DataType::LargeListView(item) => {
            DataType::LargeListView(Arc::new(clear_field_metadata(item.as_ref())))
        }
        DataType::Map(entries, sorted) => {
            DataType::Map(Arc::new(clear_field_metadata(entries.as_ref())), *sorted)
        }
        DataType::Dictionary(key_type, val_type) => DataType::Dictionary(
            key_type.clone(),
            Box::new(clear_data_type_metadata(val_type.as_ref())),
        ),
        DataType::Union(fields, mode) => {
            let (type_ids, new_fields): (Vec<i8>, Vec<FieldRef>) = fields
                .iter()
                .map(|(id, f)| (id, Arc::new(clear_field_metadata(f.as_ref()))))
                .unzip();
            UnionFields::try_new(type_ids, new_fields)
                .map(|uf| DataType::Union(uf, *mode))
                .unwrap_or_else(|_| data_type.clone())
        }
        DataType::RunEndEncoded(run_ends, values) => DataType::RunEndEncoded(
            Arc::clone(run_ends),
            Arc::new(clear_field_metadata(values.as_ref())),
        ),
        other => other.clone(),
    }
}
// SPDX-SnippetEnd

#[cfg(test)]
mod tests {
    use super::*;

    fn timestamp_field(name: &str, unit: TimeUnit, tz: Option<&str>) -> Field {
        Field::new(name, DataType::Timestamp(unit, tz.map(Into::into)), true)
    }

    fn located(name: &str, field: Field) -> (object_store::path::Path, Schema) {
        (
            object_store::path::Path::from(name),
            Schema::new(vec![field]),
        )
    }

    #[test]
    fn retags_aware_fields_participating_in_millisecond_widening() {
        // `ts` is aware microseconds (New York) in one file and aware milliseconds (UTC) in
        // another; both are retagged to the session timezone so the later widening + merge agree.
        let mut schemas = vec![
            located(
                "a",
                timestamp_field("ts", TimeUnit::Microsecond, Some("America/New_York")),
            ),
            located(
                "b",
                timestamp_field("ts", TimeUnit::Millisecond, Some("UTC")),
            ),
        ];
        normalize_widened_timestamp_timezones(&mut schemas, "America/Los_Angeles");
        let tz = Some("America/Los_Angeles".into());
        assert_eq!(
            schemas[0].1.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, tz.clone())
        );
        assert_eq!(
            schemas[1].1.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, tz)
        );
    }

    #[test]
    fn preserves_timestamp_ntz_even_for_a_widened_field() {
        // `ts` participates in the widening (aware ms in file a) but is TIMESTAMP_NTZ in file b;
        // the `None` timezone must survive so it stays distinct from the aware type.
        let mut schemas = vec![
            located(
                "a",
                timestamp_field("ts", TimeUnit::Millisecond, Some("UTC")),
            ),
            located("b", timestamp_field("ts", TimeUnit::Microsecond, None)),
        ];
        normalize_widened_timestamp_timezones(&mut schemas, "America/Los_Angeles");
        assert_eq!(
            schemas[0].1.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, Some("America/Los_Angeles".into()))
        );
        assert_eq!(
            schemas[1].1.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
    }

    #[test]
    fn leaves_microsecond_only_fields_untouched() {
        // No file has this field as aware milliseconds, so each producer label is retained
        // (the pre-existing microsecond-only case, deferred).
        let mut schemas = vec![
            located(
                "a",
                timestamp_field("ts", TimeUnit::Microsecond, Some("UTC")),
            ),
            located(
                "b",
                timestamp_field("ts", TimeUnit::Microsecond, Some("America/New_York")),
            ),
        ];
        normalize_widened_timestamp_timezones(&mut schemas, "America/Los_Angeles");
        assert_eq!(
            schemas[0].1.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
        assert_eq!(
            schemas[1].1.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("America/New_York".into()))
        );
    }
}
