// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{
    DataType, Field, Fields, IntervalUnit, Schema, SchemaRef, TimeUnit, UnionFields,
};
use datafusion::catalog::Session;
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::datasource::physical_plan::parquet::CachedParquetFileReaderFactory;
use datafusion::datasource::physical_plan::parquet::metadata::{
    DFParquetMetadata, ordering_from_parquet_metadata,
};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::parquet::arrow::parquet_to_arrow_schema;
use datafusion::parquet::basic::{
    ConvertedType, LogicalType, TimeUnit as ParquetTimeUnit, Type as PhysicalType,
};
use datafusion::parquet::file::metadata::FileMetaData;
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
use sail_cache::scope::scoped_file_metadata_cache;
use sail_common::geoarrow::extension::{GeoArrowEdges, GeoArrowWkbType};
use sail_common::spec::{self, SAIL_SPARK_INTERVAL_METADATA_KEY};
use sail_common_datafusion::data_type::{DataTypeResolver, map_dictionaries};
use sail_common_datafusion::metadata::{type_metadata, widest_interval_metadata};
use sail_common_datafusion::min_max::min_max_agg::float_file_statistics_bounds;
use sail_common_datafusion::parquet_schema::{
    SAIL_PARQUET_STORAGE_METADATA_KEY, is_parquet_integer_target, normalize_parquet_field,
    parquet_integer_cast_wraps, parquet_temporal_storage_cast, recorded_dictionary,
    validate_parquet_field,
};
use sail_common_datafusion::scan::{
    load_parquet_scan_metadata_with_validation, with_parquet_options,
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

fn fail_for_encryption_factory(options: &TableParquetOptions) -> Result<()> {
    if let Some(x) = &options.crypto.factory_id {
        Err(DataFusionError::Configuration(format!(
            "Parquet encryption factory ID is set to '{x}' but parquet encryption is unsupported"
        )))
    } else {
        Ok(())
    }
}

fn dictionary_value_type(mut data_type: &DataType) -> &DataType {
    while let DataType::Dictionary(_, value) = data_type {
        data_type = value.as_ref();
    }
    data_type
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

fn with_storage_metadata(mut field: Field, storage: Option<String>) -> Field {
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
    field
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

    fn reconcile_fields<'a>(
        &self,
        fields: &Fields,
        columns: &mut impl Iterator<Item = &'a ColumnDescPtr>,
        requested_fields: Option<&Fields>,
        map_entry: bool,
    ) -> Result<Option<Fields>> {
        let mut updated: Option<Vec<Arc<Field>>> = None;
        for (i, child) in fields.iter().enumerate() {
            let requested_child = match requested_fields {
                Some(fields) if map_entry => fields.get(i),
                Some(fields) => find_matching_struct_field(fields, child, self.matching)
                    .ok()
                    .flatten()
                    .map(|(_, field)| field),
                None => None,
            };
            let reconciled =
                self.reconcile_field(child, columns, requested_child.map(AsRef::as_ref), false)?;
            if let Some(vec) = &mut updated {
                vec.push(reconciled);
            } else if !Arc::ptr_eq(&reconciled, child) {
                let mut vec = Vec::with_capacity(fields.len());
                vec.extend(fields[..i].iter().cloned());
                vec.push(reconciled);
                updated = Some(vec);
            }
        }
        Ok(updated.map(Fields::from))
    }

    fn reconcile_field<'a>(
        &self,
        field: &Arc<Field>,
        columns: &mut impl Iterator<Item = &'a ColumnDescPtr>,
        requested: Option<&Field>,
        map_entry: bool,
    ) -> Result<Arc<Field>> {
        let data_type = dictionary_value_type(field.data_type());
        let can_reuse_outer = !matches!(field.data_type(), DataType::Dictionary(..))
            && !field
                .metadata()
                .contains_key(SAIL_PARQUET_STORAGE_METADATA_KEY);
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
                let requested_fields = match target {
                    Some(DataType::Struct(fields)) => Some(fields),
                    _ => None,
                };
                match children_options.reconcile_fields(
                    fields,
                    columns,
                    requested_fields,
                    map_entry,
                )? {
                    Some(children) => DataType::Struct(children),
                    None if can_reuse_outer => return Ok(Arc::clone(field)),
                    None => DataType::Struct(fields.clone()),
                }
            }
            DataType::List(child) => {
                let reconciled = self.reconcile_field(child, columns, item, false)?;
                if can_reuse_outer && Arc::ptr_eq(&reconciled, child) {
                    return Ok(Arc::clone(field));
                }
                DataType::List(reconciled)
            }
            DataType::ListView(child) => {
                DataType::List(self.reconcile_field(child, columns, item, false)?)
            }
            DataType::LargeList(child) => {
                let reconciled = self.reconcile_field(child, columns, item, false)?;
                if can_reuse_outer && Arc::ptr_eq(&reconciled, child) {
                    return Ok(Arc::clone(field));
                }
                DataType::LargeList(reconciled)
            }
            DataType::LargeListView(child) => {
                DataType::LargeList(self.reconcile_field(child, columns, item, false)?)
            }
            DataType::FixedSizeList(child, size) => {
                let reconciled = self.reconcile_field(child, columns, item, false)?;
                if can_reuse_outer && Arc::ptr_eq(&reconciled, child) {
                    return Ok(Arc::clone(field));
                }
                DataType::FixedSizeList(reconciled, *size)
            }
            DataType::Map(entries, sorted) => {
                let requested_entries = match target {
                    Some(DataType::Map(entries, _)) => Some(entries.as_ref()),
                    _ => None,
                };
                let reconciled = self.reconcile_field(entries, columns, requested_entries, true)?;
                if can_reuse_outer && Arc::ptr_eq(&reconciled, entries) {
                    return Ok(Arc::clone(field));
                }
                DataType::Map(reconciled, *sorted)
            }
            DataType::RunEndEncoded(run_ends, values) => {
                let requested_values = match target {
                    Some(DataType::RunEndEncoded(_, values)) => Some(values.as_ref()),
                    _ => requested,
                };
                let reconciled = self.reconcile_field(values, columns, requested_values, false)?;
                if can_reuse_outer && Arc::ptr_eq(&reconciled, values) {
                    return Ok(Arc::clone(field));
                }
                DataType::RunEndEncoded(Arc::clone(run_ends), reconciled)
            }
            DataType::Union(fields, mode) => {
                let mut updated_fields: Option<Vec<(i8, Arc<Field>)>> = None;
                for (i, (type_id, child)) in fields.iter().enumerate() {
                    let requested_child = match target {
                        Some(DataType::Union(target_fields, _)) => target_fields
                            .iter()
                            .find(|(id, _)| *id == type_id)
                            .map(|(_, f)| f.as_ref()),
                        _ => None,
                    };
                    let reconciled =
                        self.reconcile_field(child, columns, requested_child, false)?;
                    if let Some(vec) = &mut updated_fields {
                        vec.push((type_id, reconciled));
                    } else if !Arc::ptr_eq(&reconciled, child) {
                        let mut vec = Vec::with_capacity(fields.len());
                        vec.extend(fields.iter().take(i).map(|(id, f)| (id, Arc::clone(f))));
                        vec.push((type_id, reconciled));
                        updated_fields = Some(vec);
                    }
                }
                match updated_fields {
                    Some(children) => {
                        DataType::Union(children.into_iter().collect::<UnionFields>(), *mode)
                    }
                    None if can_reuse_outer => return Ok(Arc::clone(field)),
                    None => DataType::Union(fields.clone(), *mode),
                }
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
                let sanitized_dict = match (&ty, field.data_type()) {
                    (None, DataType::Dictionary(..)) => {
                        Some(map_dictionaries(field.data_type(), &recorded_dictionary))
                    }
                    _ => None,
                };
                let effective_ty = ty.or(sanitized_dict).filter(|t| t != field.data_type());
                if effective_ty.is_none()
                    && storage.is_none()
                    && !field
                        .metadata()
                        .contains_key(SAIL_PARQUET_STORAGE_METADATA_KEY)
                {
                    return Ok(Arc::clone(field));
                }
                let updated = match effective_ty {
                    Some(ty) => field.as_ref().clone().with_data_type(ty),
                    None => field.as_ref().clone(),
                };
                return Ok(Arc::new(with_storage_metadata(updated, storage)));
            }
        };
        Ok(Arc::new(with_storage_metadata(
            field.as_ref().clone().with_data_type(ty),
            None,
        )))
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
    let Some(fields) = options.reconcile_fields(
        schema.fields(),
        &mut columns,
        projection.map(|(fields, _)| fields),
        false,
    )?
    else {
        return Ok(None);
    };
    Ok((fields != schema.fields)
        .then(|| Schema::new_with_metadata(fields, schema.metadata.clone())))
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
            let metadata_cache = scoped_file_metadata_cache(
                Arc::clone(&metadata_cache),
                &group.url.object_store(),
                ctx.session_id(),
            );
            group
                .objects
                .iter()
                .map(move |object| (group.url, &group.store, Arc::clone(&metadata_cache), object))
        });

        let int96_type = int96_type.as_ref();
        let mut schemas: Vec<_> = futures::stream::iter(objects)
            .map(|(url, store, metadata_cache, object)| async move {
                let reader = DFParquetMetadata::new(store.as_ref(), object)
                    .with_metadata_size_hint(metadata_size_hint)
                    .with_file_metadata_cache(Some(metadata_cache));
                let metadata = reader.fetch_metadata().await?;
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
        let schemas = schemas.into_iter().map(|(_, mut schema)| {
            let spark_fields = schema
                .metadata
                .remove("org.apache.spark.sql.parquet.row.metadata")
                .and_then(|raw| spark_footer_fields(&raw, &resolver));
            let has_spark_schema = spark_fields.is_some();
            schema.fields = spark_fields
                .as_ref()
                .unwrap_or(&schema.fields)
                .iter()
                .map(|field| normalize_parquet_field(field, merge_timezone))
                .collect();
            if options.global.skip_metadata {
                clear_metadata(schema, has_spark_schema)
            } else {
                schema
            }
        });
        let merged = if merge_schema {
            merge_parquet_schemas(schemas, self.matching)?
        } else {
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
        let metadata_cache = scoped_file_metadata_cache(
            ctx.runtime_env().cache_manager.get_file_metadata_cache(),
            object_store_url,
            ctx.session_id(),
        );
        let metadata = DFParquetMetadata::new(store, object)
            .with_metadata_size_hint(options.global.metadata_size_hint)
            .with_file_metadata_cache(Some(metadata_cache))
            .fetch_metadata()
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
        let projected: Fields = match &input.projection {
            Some(indices) => indices
                .iter()
                .filter_map(|&i| file_schema.fields().get(i).cloned())
                .collect(),
            None => file_schema.fields().clone(),
        };
        let metadata_size_hint = options.global.metadata_size_hint;
        let mut source = with_parquet_options(ParquetSource::new(input.schema), options);

        let metadata_cache = scoped_file_metadata_cache(
            ctx.runtime_env().cache_manager.get_file_metadata_cache(),
            &input.object_store_url,
            ctx.session_id(),
        );
        let store = ctx.runtime_env().object_store(&input.object_store_url)?;

        input.file_groups = load_parquet_scan_metadata_with_validation(
            input.file_groups,
            &store,
            &metadata_cache,
            metadata_size_hint,
            ctx.config_options().execution.meta_fetch_concurrency.into(),
            |file, metadata| {
                // Physical projection pushdown selects nested leaves after this pass.
                // The expression adapter validates them once it has the final projection.
                if projected.is_empty() {
                    return Ok(());
                }
                let base_physical = parquet_to_arrow_schema(
                    metadata.schema_descr(),
                    metadata.key_value_metadata(),
                )?;
                let reconciled = reconciled_read_schema(
                    metadata,
                    &base_physical,
                    DurationHints::Storage,
                    int96_type.as_ref(),
                    None,
                    Some((&projected, self.matching)),
                )?
                .map(Arc::new);
                if let Some(schema) = &reconciled {
                    file.arrow_schema = Some(Arc::clone(schema));
                }
                let physical = reconciled.as_deref().unwrap_or(&base_physical);
                for field in projected
                    .iter()
                    .filter(|field| !field.data_type().is_nested())
                {
                    if let Some((_, actual)) =
                        find_matching_struct_field(physical.fields(), field, self.matching)?
                    {
                        validate_parquet_field(field.name(), field, actual, self.matching)?;
                    }
                }
                Ok(())
            },
        )
        .await?;
        let cached_parquet_read_factory = Arc::new(super::ListingParquetReaderFactory(
            CachedParquetFileReaderFactory::new(store, metadata_cache),
        ));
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
    let ty = match (left.data_type(), right.data_type()) {
        (a, b) if a == b => a.clone(),
        (DataType::Decimal128(a, s), DataType::Decimal128(b, t)) if s == t => {
            DataType::Decimal128(*a.max(b), *s)
        }
        (DataType::Struct(a), DataType::Struct(b)) => {
            DataType::Struct(merge_parquet_fields(a, b, matching)?)
        }
        (DataType::List(a), DataType::List(b)) => {
            DataType::List(merge_parquet_field(a, b, matching)?)
        }
        (DataType::Map(a, sorted), DataType::Map(b, _)) => {
            DataType::Map(merge_parquet_field(a, b, matching)?, *sorted)
        }
        (a, b) => {
            return plan_err!(
                "Cannot merge Parquet column '{}' with types {a} and {b}",
                left.name()
            );
        }
    };
    let mut field = left.clone().with_data_type(ty).with_nullable(nullable);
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

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/eae7bf4fa1c037c0a065d1f36d0669f5bb97a9cf/datafusion/datasource-parquet/src/file_format.rs
/// Clears all metadata (Schema level and field level) for a schema.
fn clear_metadata(schema: Schema, has_spark_schema: bool) -> Schema {
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            let metadata = if has_spark_schema
                || field
                    .metadata()
                    .contains_key(SAIL_SPARK_INTERVAL_METADATA_KEY)
            {
                type_metadata(&FieldMetadata::from(field.as_ref())).to_hashmap()
            } else {
                Default::default()
            };
            Arc::new(field.as_ref().clone().with_metadata(metadata))
        })
        .collect::<Fields>();
    Schema::new(fields)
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

    #[test]
    fn reconcile_field_zero_alloc_and_all_nested_containers() -> Result<()> {
        use bytes::Bytes;
        use datafusion::arrow::datatypes::UnionMode;
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};

        let plain_and_valid_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("plain_s", DataType::Utf8, true),
            Field::new(
                "valid_dict_s",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
            Field::new(
                "valid_struct",
                DataType::Struct(
                    vec![
                        Field::new("a", DataType::Int64, true),
                        Field::new(
                            "b",
                            DataType::Dictionary(
                                Box::new(DataType::UInt32),
                                Box::new(DataType::BinaryView),
                            ),
                            true,
                        ),
                    ]
                    .into(),
                ),
                true,
            ),
            Field::new(
                "valid_list",
                DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::Dictionary(Box::new(DataType::Int64), Box::new(DataType::LargeUtf8)),
                    true,
                ))),
                true,
            ),
            Field::new(
                "valid_large_list",
                DataType::LargeList(Arc::new(Field::new("item", DataType::Int64, true))),
                true,
            ),
            Field::new(
                "valid_fsl",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Int32, true)), 2),
                true,
            ),
            Field::new(
                "valid_map",
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(
                            vec![
                                Field::new("key", DataType::Utf8, false),
                                Field::new(
                                    "value",
                                    DataType::Dictionary(
                                        Box::new(DataType::Int32),
                                        Box::new(DataType::Utf8),
                                    ),
                                    true,
                                ),
                            ]
                            .into(),
                        ),
                        false,
                    )),
                    false,
                ),
                true,
            ),
        ]));

        let mut buf = Vec::new();
        {
            let w = ArrowWriter::try_new(&mut buf, Arc::clone(&plain_and_valid_schema), None)?;
            w.close()?;
        }
        let reader = SerializedFileReader::new(Bytes::from(buf))?;
        let file_meta = reader.metadata().file_metadata();

        // Non-dictionary and >= 32-bit string/binary dictionary fields must return None and preserve Arc::ptr_eq.
        assert!(
            reconciled_read_schema(
                file_meta,
                &plain_and_valid_schema,
                DurationHints::Storage,
                None,
                None,
                None,
            )?
            .is_none()
        );

        let mut cols = file_meta.schema_descr().columns().iter();
        let opts = ParquetReadSchema {
            durations: DurationHints::Storage,
            int96_type: None,
            matching: StructFieldMatching::Name,
            binary_as_string: None,
        };
        for orig_field in plain_and_valid_schema.fields() {
            let reconciled = opts.reconcile_field(orig_field, &mut cols, None, false)?;
            assert!(
                Arc::ptr_eq(&reconciled, orig_field),
                "expected zero-allocation Arc::clone reuse for field {}",
                orig_field.name()
            );
        }

        // Now test stacked dictionaries and all 9 nested containers (including ListView,
        // LargeListView, RunEndEncoded, and Sparse/Dense Union) directly via reconcile_field.
        let leaf_parquet_schema = Arc::new(Schema::new(vec![
            Field::new("c0", DataType::Utf8, true),
            Field::new("c1", DataType::Int64, true),
            Field::new("c2", DataType::Utf8, true),
            Field::new("c3", DataType::Utf8, true),
            Field::new("c4", DataType::Utf8, true),
            Field::new("c5", DataType::Boolean, true),
            Field::new("c6", DataType::Utf8, true),
            Field::new("c7", DataType::Boolean, true),
        ]));
        let mut leaf_buf = Vec::new();
        {
            let w = ArrowWriter::try_new(&mut leaf_buf, leaf_parquet_schema, None)?;
            w.close()?;
        }
        let leaf_reader = SerializedFileReader::new(Bytes::from(leaf_buf))?;
        let mut leaf_cols = leaf_reader
            .metadata()
            .file_metadata()
            .schema_descr()
            .columns()
            .iter();

        let dict_i8_utf8 = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
        let dict_i32_utf8 =
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        let stacked_utf8 = Arc::new(Field::new(
            "c0",
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(dict_i8_utf8.clone())),
            true,
        ));
        let stacked_int = Arc::new(Field::new(
            "c1",
            DataType::Dictionary(
                Box::new(DataType::Int8),
                Box::new(DataType::Dictionary(
                    Box::new(DataType::UInt16),
                    Box::new(DataType::Int64),
                )),
            ),
            true,
        ));
        let lv_dict = Arc::new(Field::new(
            "c2",
            DataType::ListView(Arc::new(Field::new("item", dict_i8_utf8.clone(), true))),
            true,
        ));
        let llv_dict = Arc::new(Field::new(
            "c3",
            DataType::LargeListView(Arc::new(Field::new("item", dict_i8_utf8.clone(), true))),
            true,
        ));
        let ree_dict = Arc::new(Field::new(
            "c4",
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int16, false)),
                Arc::new(Field::new("values", dict_i8_utf8.clone(), true)),
            ),
            true,
        ));
        let bool_dict =
            DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::Boolean));
        let sparse_union = Arc::new(Field::new(
            "u_sparse",
            DataType::Union(
                UnionFields::try_new(
                    vec![1, 4],
                    vec![
                        Field::new("b", bool_dict, true),
                        Field::new("s", dict_i8_utf8, true),
                    ],
                )?,
                UnionMode::Sparse,
            ),
            false,
        ));
        let dense_union_unchanged = Arc::new(Field::new(
            "u_dense",
            DataType::Union(
                UnionFields::try_new(vec![0], vec![Field::new("b", DataType::Boolean, true)])?,
                UnionMode::Dense,
            ),
            false,
        ));

        assert_eq!(
            opts.reconcile_field(&stacked_utf8, &mut leaf_cols, None, false)?
                .data_type(),
            &dict_i32_utf8
        );
        assert_eq!(
            opts.reconcile_field(&stacked_int, &mut leaf_cols, None, false)?
                .data_type(),
            &DataType::Int64
        );
        assert_eq!(
            opts.reconcile_field(&lv_dict, &mut leaf_cols, None, false)?
                .data_type(),
            &DataType::List(Arc::new(Field::new("item", dict_i32_utf8.clone(), true)))
        );
        assert_eq!(
            opts.reconcile_field(&llv_dict, &mut leaf_cols, None, false)?
                .data_type(),
            &DataType::LargeList(Arc::new(Field::new("item", dict_i32_utf8.clone(), true)))
        );
        assert_eq!(
            opts.reconcile_field(&ree_dict, &mut leaf_cols, None, false)?
                .data_type(),
            &DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int16, false)),
                Arc::new(Field::new("values", dict_i32_utf8.clone(), true)),
            )
        );
        assert_eq!(
            opts.reconcile_field(&sparse_union, &mut leaf_cols, None, false)?
                .data_type(),
            &DataType::Union(
                UnionFields::try_new(
                    vec![1, 4],
                    vec![
                        Field::new("b", DataType::Boolean, true),
                        Field::new("s", dict_i32_utf8, true),
                    ],
                )?,
                UnionMode::Sparse,
            )
        );
        let reconciled_dense =
            opts.reconcile_field(&dense_union_unchanged, &mut leaf_cols, None, false)?;
        assert!(Arc::ptr_eq(&reconciled_dense, &dense_union_unchanged));
        Ok(())
    }

    #[tokio::test]
    async fn infer_file_meta_and_scan_handle_all_dictionary_families() -> Result<()> {
        use datafusion::arrow::array::{
            ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Decimal256Array,
            DictionaryArray, FixedSizeBinaryArray, Float16Array, Int8Array, Int16Array, Int64Array,
            IntervalDayTimeArray, IntervalYearMonthArray, NullArray, RecordBatch, RunArray,
            StringArray, StringViewArray, TimestampMillisecondArray, UInt8Array, UInt16Array,
            UInt32Array,
        };
        use datafusion::arrow::datatypes::{
            ArrowPrimitiveType, Float16Type, IntervalDayTime, i256,
        };
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::physical_plan::FileGroup;
        use datafusion::datasource::source::DataSourceExec;
        use datafusion::object_store::memory::InMemory;
        use datafusion::object_store::path::Path;
        use datafusion::object_store::{ObjectStoreExt, PutPayload};
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion::physical_plan::collect;
        use datafusion::prelude::SessionContext;
        use datafusion_common::{Constraints, ScalarValue, Statistics};
        use datafusion_datasource::TableSchema;

        use crate::options::ResolveOptions;

        type F16 = <Float16Type as ArrowPrimitiveType>::Native;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "u32_dict",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::UInt32)),
                true,
            ),
            Field::new(
                "date_dict",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Date32)),
                true,
            ),
            Field::new(
                "ts_dict",
                DataType::Dictionary(
                    Box::new(DataType::UInt8),
                    Box::new(DataType::Timestamp(
                        TimeUnit::Millisecond,
                        Some("UTC".into()),
                    )),
                ),
                true,
            ),
            Field::new(
                "dec128_dict",
                DataType::Dictionary(
                    Box::new(DataType::Int16),
                    Box::new(DataType::Decimal128(10, 2)),
                ),
                true,
            ),
            Field::new(
                "dec256_dict",
                DataType::Dictionary(
                    Box::new(DataType::UInt16),
                    Box::new(DataType::Decimal256(45, 2)),
                ),
                true,
            ),
            Field::new(
                "bool_dict",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Boolean)),
                true,
            ),
            Field::new(
                "null_dict",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Null)),
                true,
            ),
            Field::new(
                "f16_dict",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Float16)),
                true,
            ),
            Field::new(
                "iv_ym_dict",
                DataType::Dictionary(
                    Box::new(DataType::Int8),
                    Box::new(DataType::Interval(IntervalUnit::YearMonth)),
                ),
                true,
            ),
            Field::new(
                "iv_dt_dict",
                DataType::Dictionary(
                    Box::new(DataType::Int8),
                    Box::new(DataType::Interval(IntervalUnit::DayTime)),
                ),
                true,
            ),
            Field::new(
                "fsb_dict",
                DataType::Dictionary(
                    Box::new(DataType::Int8),
                    Box::new(DataType::FixedSizeBinary(4)),
                ),
                true,
            ),
            Field::new(
                "utf8_dict",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                true,
            ),
            Field::new(
                "view_dict",
                DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::Utf8View)),
                true,
            ),
            Field::new(
                "bin_dict",
                DataType::Dictionary(Box::new(DataType::Int16), Box::new(DataType::Binary)),
                true,
            ),
            Field::new(
                "ree_dict",
                DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int16, false)),
                    Arc::new(Field::new(
                        "values",
                        DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                        true,
                    )),
                ),
                true,
            ),
        ]));

        let make_batch = |batch_idx: usize| -> Result<RecordBatch> {
            let n = 100usize;
            let base = batch_idx * n;
            let i8_keys = Int8Array::from_iter_values((0..n).map(|i| i as i8));
            let u8_keys = UInt8Array::from_iter_values((0..n).map(|i| i as u8));
            let i16_keys = Int16Array::from_iter_values((0..n).map(|i| i as i16));
            let u16_keys = UInt16Array::from_iter_values((0..n).map(|i| i as u16));

            let u32_vals: ArrayRef = Arc::new(UInt32Array::from_iter_values((0..n).map(|i| {
                if batch_idx == 2 && i == n - 1 {
                    u32::MAX
                } else {
                    10 + (base + i) as u32
                }
            })));
            let date_vals: ArrayRef = Arc::new(Date32Array::from_iter_values(
                (0..n).map(|i| (base + i) as i32),
            ));
            let ts_vals: ArrayRef = Arc::new(
                TimestampMillisecondArray::from_iter_values(
                    (0..n).map(|i| 1_700_000_000_000i64 + (base + i) as i64 * 1000),
                )
                .with_timezone("UTC"),
            );
            let dec128_vals: ArrayRef = Arc::new(
                Decimal128Array::from_iter_values((0..n).map(|i| (base + i) as i128 * 125))
                    .with_precision_and_scale(10, 2)?,
            );
            let dec256_vals: ArrayRef = Arc::new(
                Decimal256Array::from_iter_values(
                    (0..n).map(|i| i256::from_i128((base + i) as i128 * 250)),
                )
                .with_precision_and_scale(45, 2)?,
            );
            let bool_keys = Int8Array::from_iter_values((0..n).map(|i| (i % 2) as i8));
            let bool_vals: ArrayRef = Arc::new(BooleanArray::from(vec![false, true]));
            let null_keys = Int8Array::from_iter_values((0..n).map(|_| 0i8));
            let null_vals: ArrayRef = Arc::new(NullArray::new(1));
            let f16_vals: ArrayRef = Arc::new(Float16Array::from_iter_values(
                (0..n).map(|i| F16::from_f32(i as f32 * 0.25)),
            ));
            let iv_ym_vals: ArrayRef = Arc::new(IntervalYearMonthArray::from_iter_values(
                (0..n).map(|i| (base + i) as i32),
            ));
            let iv_dt_vals: ArrayRef = Arc::new(IntervalDayTimeArray::from_iter_values(
                (0..n).map(|i| IntervalDayTime::new(i as i32, (i * 100) as i32)),
            ));
            let fsb_items: Vec<[u8; 4]> =
                (0..n).map(|i| ((base + i) as u32).to_be_bytes()).collect();
            let fsb_vals: ArrayRef =
                Arc::new(FixedSizeBinaryArray::try_from_iter(fsb_items.iter())?);
            let utf8_vals: ArrayRef = Arc::new(StringArray::from_iter_values(
                (0..n).map(|i| format!("str_{}", base + i)),
            ));
            let view_vals: ArrayRef = Arc::new(StringViewArray::from_iter_values(
                (0..n).map(|i| format!("long_string_view_entry_{}", base + i)),
            ));
            let bin_vals: ArrayRef = Arc::new(BinaryArray::from_iter_values(
                (0..n).map(|i| format!("bin_{}", base + i).into_bytes()),
            ));
            let ree_inner: ArrayRef = Arc::new(DictionaryArray::try_new(
                i8_keys.clone(),
                Arc::clone(&utf8_vals),
            )?);
            let run_ends = Int16Array::from_iter_values((1..=n).map(|i| i as i16));
            let ree_arr: ArrayRef = Arc::new(RunArray::try_new(&run_ends, ree_inner.as_ref())?);

            Ok(RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from_iter_values(
                        (0..n).map(|i| (base + i) as i64),
                    )),
                    Arc::new(DictionaryArray::try_new(i8_keys.clone(), u32_vals)?),
                    Arc::new(DictionaryArray::try_new(i8_keys.clone(), date_vals)?),
                    Arc::new(DictionaryArray::try_new(u8_keys.clone(), ts_vals)?),
                    Arc::new(DictionaryArray::try_new(i16_keys.clone(), dec128_vals)?),
                    Arc::new(DictionaryArray::try_new(u16_keys, dec256_vals)?),
                    Arc::new(DictionaryArray::try_new(bool_keys, bool_vals)?),
                    Arc::new(DictionaryArray::try_new(null_keys, null_vals)?),
                    Arc::new(DictionaryArray::try_new(i8_keys.clone(), f16_vals)?),
                    Arc::new(DictionaryArray::try_new(i8_keys.clone(), iv_ym_vals)?),
                    Arc::new(DictionaryArray::try_new(i8_keys.clone(), iv_dt_vals)?),
                    Arc::new(DictionaryArray::try_new(i8_keys.clone(), fsb_vals)?),
                    Arc::new(DictionaryArray::try_new(i8_keys, utf8_vals)?),
                    Arc::new(DictionaryArray::try_new(u8_keys, view_vals)?),
                    Arc::new(DictionaryArray::try_new(i16_keys, bin_vals)?),
                    ree_arr,
                ],
            )?)
        };

        let mut buf = Vec::new();
        {
            let mut w = ArrowWriter::try_new(&mut buf, Arc::clone(&schema), None)?;
            w.write(&make_batch(0)?)?;
            w.write(&make_batch(1)?)?;
            w.write(&make_batch(2)?)?;
            w.close()?;
        }

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("all_dict_families.parquet");
        store.put(&path, PutPayload::from(buf)).await?;
        let obj_meta = store.head(&path).await?;
        let url = ObjectStoreUrl::parse("memory://parquet_read_dict_test/")?;

        let ctx = SessionContext::new();
        ctx.runtime_env()
            .register_object_store(url.as_ref(), Arc::clone(&store));
        let state = ctx.state();

        let format = ParquetReadFormat {
            options: ParquetReadOptions::resolve(&state, vec![]).map_err(DataFusionError::from)?,
            matching: StructFieldMatching::Name,
            duration_hints: DurationHints::All,
        };

        // Logical schema normalized as infer_schema produces (with date_dict read as YearMonth
        // interval to exercise temporal storage cast in infer_file_meta & scan!).
        let logical_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("u32_dict", DataType::Int64, true),
            Field::new(
                "date_dict",
                DataType::Interval(IntervalUnit::YearMonth),
                true,
            ),
            Field::new(
                "ts_dict",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new("dec128_dict", DataType::Decimal128(10, 2), true),
            Field::new("dec256_dict", DataType::Decimal256(45, 2), true),
            Field::new("bool_dict", DataType::Boolean, true),
            Field::new("null_dict", DataType::Null, true),
            Field::new("f16_dict", DataType::Float16, true),
            Field::new(
                "iv_ym_dict",
                DataType::Interval(IntervalUnit::YearMonth),
                true,
            ),
            Field::new(
                "iv_dt_dict",
                DataType::Interval(IntervalUnit::DayTime),
                true,
            ),
            Field::new("fsb_dict", DataType::Binary, true),
            Field::new("utf8_dict", DataType::Utf8, true),
            Field::new("view_dict", DataType::Utf8, true),
            Field::new("bin_dict", DataType::Binary, true),
            Field::new("ree_dict", DataType::Utf8, true),
        ]));

        let meta = format
            .infer_file_meta(
                &state,
                &store,
                &url,
                &obj_meta,
                Arc::clone(&logical_schema),
                CompressionTypeVariant::UNCOMPRESSED,
            )
            .await?;
        assert_eq!(meta.statistics.num_rows, Precision::Exact(300));
        // Unsigned UInt32 wrapped in Dictionary(Int8, UInt32) must widen statistics to Int64!
        assert_eq!(
            meta.statistics.column_statistics[1].min_value,
            Precision::Exact(ScalarValue::Int64(Some(10)))
        );
        assert_eq!(
            meta.statistics.column_statistics[1].max_value,
            Precision::Exact(ScalarValue::Int64(Some(i64::from(u32::MAX))))
        );
        // Temporal Date32 wrapped in Dictionary(Int8, Date32) read as YearMonth interval!
        assert_eq!(
            meta.statistics.column_statistics[2].min_value,
            Precision::Exact(ScalarValue::IntervalYearMonth(Some(0)))
        );
        assert_eq!(
            meta.statistics.column_statistics[2].max_value,
            Precision::Exact(ScalarValue::IntervalYearMonth(Some(299)))
        );

        let scan_cfg = format
            .scan(
                &state,
                ListingScanInput {
                    object_store_url: url,
                    file_groups: vec![FileGroup::new(vec![PartitionedFile::from(obj_meta)])],
                    constraints: Constraints::default(),
                    projection: None,
                    limit: None,
                    preserve_order: false,
                    output_ordering: vec![],
                    statistics: Statistics::new_unknown(&logical_schema),
                    output_partitioning: None,
                    schema: TableSchema::from(Arc::clone(&logical_schema)),
                    compression: CompressionTypeVariant::UNCOMPRESSED,
                },
            )
            .await?;
        let exec = DataSourceExec::from_data_source(scan_cfg);
        let batches = collect(exec, ctx.task_ctx()).await?;
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 300);
        Ok(())
    }
}
