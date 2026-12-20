// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{
    DataType, Field, Fields, IntervalUnit, Schema, SchemaRef, TimeUnit,
};
use datafusion::catalog::Session;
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
use sail_cache::scope::{
    ScopedParquetFileReaderFactory, ScopedParquetMetadataFetcher, fetch_scoped_parquet_metadata,
};
use sail_common::geoarrow::extension::{GeoArrowEdges, GeoArrowWkbType};
use sail_common::spec::{self, SAIL_SPARK_INTERVAL_METADATA_KEY};
use sail_common_datafusion::array::record_batch::normalize_field_timestamps_to_utc;
use sail_common_datafusion::data_type::DataTypeResolver;
use sail_common_datafusion::metadata::{
    SAIL_PARQUET_TIMESTAMP_NANOS_METADATA_KEY, field_has_parquet_timestamp_nanos, type_metadata,
    widest_interval_metadata,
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
    options
        .global
        .coerce_int96
        .map(|unit| DataType::Timestamp(unit.into(), Some(Arc::from("UTC"))))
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
            DataType::RunEndEncoded(run_ends, values) => DataType::RunEndEncoded(
                Arc::clone(run_ends),
                self.reconcile_field(values, columns, None, false)?,
            ),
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
                let nanos_timestamp = physical == PhysicalType::INT64 && is_nanos_timestamp(column);
                let ty = match data_type {
                    _ if raw_decimal => Some(DataType::Binary),
                    DataType::Timestamp(_, None) if physical == PhysicalType::INT96 => {
                        self.int96_type.cloned()
                    }
                    DataType::Timestamp(_, zone) if is_nanos_timestamp(column) => {
                        Some(DataType::Timestamp(
                            TimeUnit::Nanosecond,
                            zone.as_ref().map(|_| Arc::from("UTC")),
                        ))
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
                let has_nanos_meta = field
                    .metadata()
                    .contains_key(SAIL_PARQUET_TIMESTAMP_NANOS_METADATA_KEY);
                if ty.is_none()
                    && storage.is_none()
                    && nanos_timestamp == has_nanos_meta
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
                if nanos_timestamp {
                    field.metadata_mut().insert(
                        SAIL_PARQUET_TIMESTAMP_NANOS_METADATA_KEY.to_owned(),
                        "true".to_owned(),
                    );
                } else {
                    field
                        .metadata_mut()
                        .remove(SAIL_PARQUET_TIMESTAMP_NANOS_METADATA_KEY);
                }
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
pub fn infer_parquet_file_schema(arrow_metadata: &ArrowReaderMetadata) -> Result<SchemaRef> {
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
        session_timezone: Arc::from("UTC"),
        default_timestamp_ltz: true,
        use_large_var_types: false,
    };
    let spark_fields = schema
        .metadata
        .remove("org.apache.spark.sql.parquet.row.metadata")
        .and_then(|raw| spark_footer_fields(&raw, &resolver))
        .map(|fields| {
            propagate_parquet_timestamp_nanos_fields(
                &fields,
                &schema.fields,
                StructFieldMatching::Name,
            )
        });
    let fields = match spark_fields {
        Some(fields) => fields.iter().map(normalize_parquet_field).collect(),
        None => schema
            .fields
            .iter()
            .map(normalize_field_timestamps_to_utc)
            .collect(),
    };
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

fn propagate_parquet_timestamp_nanos_fields(
    spark_fields: &Fields,
    physical_fields: &Fields,
    matching: StructFieldMatching,
) -> Fields {
    spark_fields
        .iter()
        .map(|spark_field| {
            find_matching_struct_field(physical_fields, spark_field, matching)
                .ok()
                .flatten()
                .map(|(_, phys_field)| {
                    propagate_parquet_timestamp_nanos_field(spark_field, phys_field, matching)
                })
                .unwrap_or_else(|| Arc::clone(spark_field))
        })
        .collect()
}

fn propagate_parquet_timestamp_nanos_field(
    spark_field: &Arc<Field>,
    phys_field: &Arc<Field>,
    matching: StructFieldMatching,
) -> Arc<Field> {
    let phys_dt = dictionary_value_type(phys_field.data_type());
    let new_ty = match (spark_field.data_type(), phys_dt) {
        (DataType::Struct(s_fields), DataType::Struct(p_fields)) => DataType::Struct(
            propagate_parquet_timestamp_nanos_fields(s_fields, p_fields, matching),
        ),
        (
            DataType::List(s),
            DataType::List(p)
            | DataType::LargeList(p)
            | DataType::FixedSizeList(p, _)
            | DataType::ListView(p)
            | DataType::LargeListView(p),
        ) => DataType::List(propagate_parquet_timestamp_nanos_field(s, p, matching)),
        (
            DataType::LargeList(s),
            DataType::List(p)
            | DataType::LargeList(p)
            | DataType::FixedSizeList(p, _)
            | DataType::ListView(p)
            | DataType::LargeListView(p),
        ) => DataType::LargeList(propagate_parquet_timestamp_nanos_field(s, p, matching)),
        (
            DataType::FixedSizeList(s, n),
            DataType::List(p)
            | DataType::LargeList(p)
            | DataType::FixedSizeList(p, _)
            | DataType::ListView(p)
            | DataType::LargeListView(p),
        ) => DataType::FixedSizeList(propagate_parquet_timestamp_nanos_field(s, p, matching), *n),
        (
            DataType::ListView(s),
            DataType::List(p)
            | DataType::LargeList(p)
            | DataType::FixedSizeList(p, _)
            | DataType::ListView(p)
            | DataType::LargeListView(p),
        ) => DataType::ListView(propagate_parquet_timestamp_nanos_field(s, p, matching)),
        (
            DataType::LargeListView(s),
            DataType::List(p)
            | DataType::LargeList(p)
            | DataType::FixedSizeList(p, _)
            | DataType::ListView(p)
            | DataType::LargeListView(p),
        ) => DataType::LargeListView(propagate_parquet_timestamp_nanos_field(s, p, matching)),
        (DataType::Map(s_entries, sorted), DataType::Map(p_entries, _)) => {
            let (DataType::Struct(s_kv), DataType::Struct(p_kv)) =
                (s_entries.data_type(), p_entries.data_type())
            else {
                return Arc::clone(spark_field);
            };
            let new_kv: Fields = s_kv
                .iter()
                .zip(p_kv.iter())
                .map(|(s_child, p_child)| {
                    propagate_parquet_timestamp_nanos_field(s_child, p_child, matching)
                })
                .collect();
            let entries = Arc::new(
                s_entries
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::Struct(new_kv)),
            );
            DataType::Map(entries, *sorted)
        }
        (DataType::RunEndEncoded(ends, s_val), DataType::RunEndEncoded(_, p_val)) => {
            DataType::RunEndEncoded(
                Arc::clone(ends),
                propagate_parquet_timestamp_nanos_field(s_val, p_val, matching),
            )
        }
        _ => {
            if matches!(
                dictionary_value_type(spark_field.data_type()),
                DataType::Timestamp(TimeUnit::Nanosecond, _)
            ) && field_has_parquet_timestamp_nanos(phys_field)
                && !spark_field
                    .metadata()
                    .contains_key(SAIL_PARQUET_TIMESTAMP_NANOS_METADATA_KEY)
            {
                let mut f = spark_field.as_ref().clone();
                f.metadata_mut().insert(
                    SAIL_PARQUET_TIMESTAMP_NANOS_METADATA_KEY.to_owned(),
                    "true".to_owned(),
                );
                return Arc::new(f);
            }
            return Arc::clone(spark_field);
        }
    };
    if &new_ty == spark_field.data_type() {
        Arc::clone(spark_field)
    } else {
        Arc::new(spark_field.as_ref().clone().with_data_type(new_ty))
    }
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
                    .fetch_metadata(store, object, metadata_size_hint, None)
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

        let merge_schema = self.options.merge_schema == Some(true);
        let resolver = DataTypeResolver {
            session_timezone: Arc::from("UTC"),
            default_timestamp_ltz: true,
            use_large_var_types: false,
        };
        let schemas = schemas.into_iter().map(|(_, mut schema)| {
            let spark_fields = schema
                .metadata
                .remove("org.apache.spark.sql.parquet.row.metadata")
                .and_then(|raw| spark_footer_fields(&raw, &resolver))
                .map(|fields| {
                    propagate_parquet_timestamp_nanos_fields(&fields, &schema.fields, self.matching)
                });
            let has_spark_schema = spark_fields.is_some();
            schema.fields = spark_fields
                .as_ref()
                .unwrap_or(&schema.fields)
                .iter()
                .map(normalize_parquet_field)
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
        let metadata_cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
        let metadata = fetch_scoped_parquet_metadata(
            store.as_ref(),
            object_store_url,
            ctx,
            metadata_cache.as_ref(),
            object,
            options.global.metadata_size_hint,
            None,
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
            |file, metadata| {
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
        (DataType::RunEndEncoded(ends, a), DataType::RunEndEncoded(_, b)) => {
            DataType::RunEndEncoded(Arc::clone(ends), merge_parquet_field(a, b, matching)?)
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
        DataType::Timestamp(TimeUnit::Nanosecond, _)
    ) && (field_has_parquet_timestamp_nanos(left) || field_has_parquet_timestamp_nanos(right))
    {
        field.metadata_mut().insert(
            SAIL_PARQUET_TIMESTAMP_NANOS_METADATA_KEY.to_owned(),
            "true".to_owned(),
        );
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

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/eae7bf4fa1c037c0a065d1f36d0669f5bb97a9cf/datafusion/datasource-parquet/src/file_format.rs
/// Clears all metadata (Schema level and field level) for a schema.
fn clear_metadata(schema: Schema, has_spark_schema: bool) -> Schema {
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            let metadata = if has_spark_schema {
                type_metadata(&FieldMetadata::from(field.as_ref())).to_hashmap()
            } else {
                field
                    .metadata()
                    .iter()
                    .filter(|(key, _)| {
                        matches!(
                            key.as_str(),
                            SAIL_SPARK_INTERVAL_METADATA_KEY
                                | SAIL_PARQUET_TIMESTAMP_NANOS_METADATA_KEY
                        )
                    })
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect()
            };
            Arc::new(field.as_ref().clone().with_metadata(metadata))
        })
        .collect::<Fields>();
    Schema::new(fields)
}
// SPDX-SnippetEnd
