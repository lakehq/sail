// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::fmt::Debug;
use std::marker::PhantomData;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::datasource::physical_plan::FileSinkConfig;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::functions::core::get_field;
use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
use datafusion::logical_expr::{
    Expr, ExprSchemable, Extension, HigherOrderUDF, LogicalPlan, LogicalPlanBuilder, ScalarUDF,
    TableSource, cast, lambda, lit, when,
};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{LexRequirement, OrderingRequirements, Partitioning, PhysicalExpr};
use datafusion::physical_expr_common::sort_expr::LexOrdering;
use datafusion::physical_optimizer::output_requirements::OutputRequirementExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{Distribution, ExecutionPlan};
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{
    Column as LogicalColumn, DFSchema, Result, ScalarValue, Statistics, not_impl_err,
    plan_datafusion_err, plan_err,
};
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::source::DataSourceExec;
use datafusion_datasource::{ListingTableUrl, TableSchema};
use futures::TryStreamExt;
use object_store::{ObjectMeta, ObjectStore};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::utils::hive_partition::escape_path_name;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::datasource::{
    CatalogFileCommit, DataSource, OptionLayer, RegisteredPartition, SinkInfo, SinkMode,
    SourceInfo, find_path_in_options, get_partition_columns_and_file_schema,
};
use sail_common_datafusion::error::ReadPathError;
use sail_common_datafusion::schema::{nullable_query_field, nullable_query_schema};
use sail_common_datafusion::schema_evolution::StructFieldMatching;
use sail_common_datafusion::session::time_zone::session_time_zone;
use sail_function::scalar::array::array_transform::ArrayTransform;
use sail_function::scalar::conversion::to_string::ToUtf8;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::date_format::DateFormat;
use sail_function::scalar::datetime::time::{Time, time_precision_for_data_type};
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::utils::format::DateTimeFormat;
use sail_function::scalar::map::transform_keys::TransformKeys;
use sail_function::scalar::map::transform_values::TransformValues;
use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;
use url::Url;
use uuid::Uuid;

use crate::formats::json::source::{
    SAIL_JSON_TEMPORAL_LTZ, SAIL_JSON_TEMPORAL_LTZ_STRICT, SAIL_JSON_TEMPORAL_METADATA_KEY,
    SAIL_JSON_TEMPORAL_STRING, SAIL_JSON_TEMPORAL_STRING_STRICT, is_json_temporal_ltz_field,
    json_temporal_ltz_data_type,
};
use crate::listing::catalog_commit::validate_format_partition_options;
use crate::listing::commit::FileWriteOverwriteMode;
use crate::listing::partition::{
    boolean_option, read_option, resolve_base_path, schema_names_match, split_discovered_partitions,
};
use crate::listing::partition_write::append_partition_directory;
use crate::listing::table::{ListingTableSource, ListingTableSourceConfig, RegisteredReadOptions};
use crate::listing::union_udf::{UnionExtractByTypeId, UnionRebuild};
use crate::listing::utils::{SchemaSampling, rewrite_unsupported_fields, sample_listing_files};
use crate::listing::write::{FileWriteNode, FileWriteOptions};
use crate::url::{
    PathGlobFilter, resolve_catalog_read_urls, resolve_catalog_writer_url,
    resolve_listing_writer_url, resolve_read_urls,
};

/// A trait for creating format instances when reading and writing listing files.
pub trait FormatFactory: Debug + Send + Sync + 'static {
    type Read: ReadFormat;
    type Write: WriteFormat;

    /// The name of the format.
    fn name() -> &'static str;

    /// Creates the read format.
    fn read(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Read>;

    /// Creates the write format.
    fn write(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Write>;

    /// Resolves table-level options used for catalog write compatibility validation.
    fn catalog_table_options(
        ctx: &dyn Session,
        options: Vec<OptionLayer>,
    ) -> Result<Vec<(String, String)>> {
        Ok(Self::write(ctx, options)?.catalog_write_options())
    }
}

/// A trait for format-specific logic for reading listing files.
#[async_trait]
pub trait ReadFormat: Debug + Send + Sync + 'static {
    /// Whether a zero-byte file can produce a row during a scan.
    fn reads_empty_files(&self) -> bool {
        false
    }

    fn configure_schema_inference(
        &mut self,
        _ctx: &dyn Session,
        _hadoop_paths: bool,
        _case_sensitive: bool,
    ) -> Result<SchemaSampling> {
        Ok(SchemaSampling::Sample)
    }

    /// Per-file column identity used to calculate and cache statistics.
    fn statistics_field_matching(&self) -> StructFieldMatching {
        StructFieldMatching::Name
    }

    async fn infer_compression(
        &self,
        ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
    ) -> Result<CompressionTypeVariant>;

    /// Infer the file schema from the given files.
    async fn infer_schema(
        &self,
        ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
        compression: CompressionTypeVariant,
    ) -> Result<SchemaRef>;

    /// Infer file-level metadata needed for planning.
    /// The metadata includes statistics and ordering.
    async fn infer_file_meta(
        &self,
        ctx: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        object_store_url: &ObjectStoreUrl,
        object: &ObjectMeta,
        file_schema: SchemaRef,
        compression: CompressionTypeVariant,
    ) -> Result<ListingFileMeta> {
        let _ = (ctx, store, object_store_url, object, compression);
        Ok(ListingFileMeta {
            statistics: Statistics::new_unknown(&file_schema),
            ordering: None,
        })
    }

    /// Build a scan configuration for listing reads.
    async fn scan(&self, ctx: &dyn Session, input: ListingScanInput) -> Result<FileScanConfig>;

    /// Build a physical execution plan for listing reads.
    async fn scan_exec(
        &self,
        ctx: &dyn Session,
        input: ListingScanInput,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let config = self.scan(ctx, input).await?;
        Ok(DataSourceExec::from_data_source(config))
    }

    /// File-name glob restricting which listed files compose the dataset.
    fn path_glob_filter(&self) -> Option<&str> {
        None
    }
}

#[derive(Debug)]
pub struct ListingFileSample<'a> {
    pub url: &'a ListingTableUrl,
    pub store: Arc<dyn ObjectStore>,
    pub objects: Vec<ObjectMeta>,
    pub(super) has_listed_file: bool,
}

#[derive(Debug, Clone)]
pub struct ListingFileMeta {
    pub statistics: Statistics,
    pub ordering: Option<LexOrdering>,
}

#[derive(Debug)]
pub struct ListingScanInput {
    pub object_store_url: ObjectStoreUrl,
    pub file_groups: Vec<FileGroup>,
    pub constraints: datafusion_common::Constraints,
    pub projection: Option<Vec<usize>>,
    pub limit: Option<usize>,
    pub preserve_order: bool,
    pub output_ordering: Vec<LexOrdering>,
    pub statistics: Statistics,
    pub output_partitioning: Option<Partitioning>,
    pub schema: TableSchema,
    pub compression: CompressionTypeVariant,
}

/// Configuration for creating a listing-file sink execution plan.
pub struct ListingSinkInput {
    pub input: Arc<dyn ExecutionPlan>,
    pub sink: FileSinkConfig,
    pub sort_order: Option<LexRequirement>,
    pub partition_time_zone: Option<String>,
    pub partition_ansi_mode: bool,
    /// The identifier of the write, shared by all files that the write produces.
    pub write_id: Uuid,
    /// How the write replaces existing content in the table directory.
    /// This is for the formats that replace the content themselves.
    pub overwrite: FileWriteOverwriteMode,
    /// External catalog table and partition commit configuration, if tracked.
    pub catalog_commit: Option<CatalogFileCommit>,
}

/// A trait for format-specific logic for writing listing files.
#[async_trait]
pub trait WriteFormat: Debug + Send + Sync + 'static {
    async fn sink(
        &self,
        ctx: &dyn Session,
        input: ListingSinkInput,
    ) -> Result<Arc<dyn ExecutionPlan>>;

    /// Whether the plan of the sink writes the table directory itself: naming
    /// partition directories from the values of the partition columns and
    /// replacing existing files when the write overwrites. Formats that use
    /// DataFusion's file sink return `false`, so the planner formats partition
    /// values as strings beforehand and deletes existing files before the sink runs.
    fn writes_table_directory(&self) -> bool {
        false
    }

    /// Effective format write options used to check compatibility against existing
    /// catalog partition storage descriptors before publishing files.
    fn catalog_write_options(&self) -> Vec<(String, String)> {
        vec![]
    }
}

#[derive(Debug, Default)]
pub struct ListingDataSource<T: FormatFactory> {
    phantom: PhantomData<T>,
}

impl<T: FormatFactory> ListingDataSource<T> {
    async fn create_listing_source(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<ListingTableSource> {
        let SourceInfo {
            paths,
            lakehouse_table,
            schema,
            constraints,
            partition_by,
            bucket_by: _,
            sort_order,
            options,
            read_case_sensitive,
            snapshot_pins: _,
        } = info;

        let recursive = boolean_option(
            "recursiveFileLookup",
            read_option(&options, "recursiveFileLookup"),
            false,
        )?;
        if recursive && !partition_by.is_empty() {
            return plan_err!("recursiveFileLookup is not supported for a partitioned table");
        }
        let partition_directories_only = options.iter().any(|layer| matches!(layer, OptionLayer::TablePropertyList {items} if items.iter().any(|(key,value)|key == sail_common_datafusion::catalog::iceberg::MIGRATION_BACKUP_PROPERTY && value == "true")));
        let path = read_option(&options, "basePath");
        let partition_time_zone = read_option(&options, "timeZone").map(str::to_owned);
        let mut read_format = T::read(ctx, options.clone())?;
        let hadoop_paths = path.is_some() || recursive;
        let sampling =
            read_format.configure_schema_inference(ctx, hadoop_paths, read_case_sensitive)?;
        let hadoop_paths = hadoop_paths
            || matches!(
                sampling,
                SchemaSampling::SingleParquet | SchemaSampling::MergeParquet { .. }
            );
        let parquet_path_read = T::name() == "parquet" && lakehouse_table.is_none();
        let urls = if lakehouse_table.is_some() {
            resolve_catalog_read_urls(ctx, paths, hadoop_paths).await?
        } else {
            resolve_read_urls(ctx, paths, hadoop_paths, parquet_path_read).await?
        };
        let base_path = (hadoop_paths && !recursive)
            .then(|| resolve_base_path(ctx, read_case_sensitive, &options, &urls, path))
            .transpose()?;
        let path_glob_filter = read_format
            .path_glob_filter()
            .map(PathGlobFilter::parse)
            .transpose()?;
        let (sampled_files, discovery) = sample_listing_files(
            ctx,
            &urls,
            path_glob_filter.as_ref(),
            partition_directories_only,
            base_path.as_ref(),
            recursive,
            false,
            sampling,
        )
        .await?;
        let explicit_schema = schema.filter(|s| !s.fields().is_empty());
        let inferred = discovery.fields(base_path.as_ref(), explicit_schema.as_ref())?;
        let inferred_names: Vec<_> = inferred.iter().map(|f| f.name().clone()).collect();
        let compression = read_format.infer_compression(ctx, &sampled_files).await?;

        let positional_partitions =
            !inferred.is_empty() && base_path.is_some() && matches!(T::name(), "csv" | "text");
        let has_explicit_schema = explicit_schema.is_some();
        let (schema, physical) = match explicit_schema {
            Some(schema) => {
                // Parquet, Arrow, and Avro resolve requested fields per file,
                // including case-insensitive matches.
                let physical = if matches!(T::name(), "parquet" | "arrow" | "avro")
                    || (read_case_sensitive && !positional_partitions)
                {
                    None
                } else {
                    read_format
                        .infer_schema(ctx, &sampled_files, compression)
                        .await
                        .ok()
                };
                // Spark matches a user-specified schema against the physical file
                // columns case-insensitively by default (`spark.sql.caseSensitive=false`).
                // Reconcile the user column names to the physical names up front so that both
                // the file stats and reader (which resolve columns by exact name) find the data.
                let schema = if read_case_sensitive {
                    schema
                } else if let Some(physical) = &physical {
                    let partition_names: &[String] = if base_path.is_none() {
                        &[]
                    } else if partition_by.is_empty() {
                        &inferred_names
                    } else {
                        &partition_by
                    };
                    reconcile_schema_names_case_insensitive(schema, physical, partition_names)?
                } else {
                    // Keeps the user schema if physical schema inference is unavailable.
                    schema
                };
                (Arc::new(schema), physical)
            }
            None => {
                let format = T::name();
                if (hadoop_paths || parquet_path_read)
                    && matches!(format, "csv" | "json" | "parquet")
                    && !sampled_files.iter().any(|sample| {
                        !sample.objects.is_empty()
                            || (format != "parquet" && sample.has_listed_file)
                    })
                {
                    if parquet_path_read {
                        let locations = urls
                            .iter()
                            .flatten()
                            .map(|root| root.url.as_str())
                            .collect::<Vec<_>>()
                            .join(", ");
                        return Err(ReadPathError::UnableToInferSchema {
                            format: "Parquet".into(),
                            locations,
                        }
                        .into());
                    }
                    return plan_err!(
                        "[UNABLE_TO_INFER_SCHEMA] Unable to infer schema for {format}. It must be specified manually."
                    );
                }
                let schema = read_format
                    .infer_schema(ctx, &sampled_files, compression)
                    .await?;
                (rewrite_unsupported_fields(schema), None)
            }
        };

        let (schema, partition_fields, output_columns) = if base_path.is_some()
            && partition_by.is_empty()
        {
            split_discovered_partitions(
                &schema,
                inferred,
                has_explicit_schema,
                read_case_sensitive,
                if positional_partitions && has_explicit_schema {
                    physical.as_deref()
                } else {
                    positional_partitions.then_some(schema.as_ref())
                },
            )
        } else if has_explicit_schema {
            let partition_by = if partition_by.is_empty() {
                inferred_names
                    .iter()
                    .filter(|name| {
                        schema
                            .fields()
                            .iter()
                            .any(|f| f.name().eq_ignore_ascii_case(name))
                    })
                    .cloned()
                    .collect()
            } else {
                partition_by
            };
            let (fields, schema) = get_partition_columns_and_file_schema(&schema, partition_by)?;
            (Arc::new(schema), fields, None)
        } else if partition_by.is_empty() {
            (schema, inferred, None)
        } else {
            (
                schema,
                partition_by
                    .into_iter()
                    .map(|col| Arc::new(Field::new(col, DataType::Utf8, false)))
                    .collect(),
                None,
            )
        };
        if !inferred_names.is_empty() && !partition_fields.is_empty() {
            if base_path.is_none() && urls.iter().flatten().any(|root| !root.url.is_collection()) {
                return plan_err!(
                    "Can't create a partitioned table backed by a single file, perhaps the URL is missing a trailing slash?"
                );
            }
            // Catalog tables may declare only a prefix of the discovered partitions.
            let names: Vec<_> = partition_fields.iter().map(|f| f.name()).collect();
            if names.len() > inferred_names.len()
                || names.iter().zip(&inferred_names).any(|(actual, expected)| {
                    !schema_names_match(
                        actual,
                        expected,
                        base_path.is_none() || read_case_sensitive,
                    )
                })
            {
                return plan_err!(
                    "Inferred partitions to be {inferred_names:?}, but got {names:?}"
                );
            }
        }

        // File-backed listing reads treat data and partition columns as nullable
        // recursively, matching Spark's `asNullable` semantics on file sources.
        let schema = nullable_listing_table_schema(schema.as_ref(), partition_fields);
        let base_path = base_path
            .map(|options| {
                discovery
                    .resolve_values(&options, schema.table_partition_cols())
                    .map(Arc::new)
            })
            .transpose()?;
        let output_projection = output_columns
            .map(|names| {
                names
                    .iter()
                    .map(|name| schema.table_schema().index_of(name))
                    .collect::<Result<Vec<_>, _>>()
            })
            .transpose()?;
        ListingTableSource::try_new(ListingTableSourceConfig {
            output_projection,
            table_paths: urls.into_iter().flatten().map(|url| (url, None)).collect(),
            recursive_file_lookup: recursive,
            base_path,
            schema,
            constraints,
            file_sort_order: vec![sort_order],
            collect_stat: ctx.config().collect_statistics(),
            target_partitions: ctx.config().target_partitions(),
            read_format: Arc::new(read_format),
            path_glob_filter,
            partition_directories_only,
            partition_time_zone,
            compression,
        })
    }
}

#[async_trait]
impl<T: FormatFactory> DataSource for ListingDataSource<T> {
    fn name(&self) -> &str {
        T::name()
    }

    async fn create_source(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<Arc<dyn TableSource>> {
        Ok(Arc::new(self.create_listing_source(ctx, info).await?))
    }

    async fn infer_file_table_schema(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<Option<(SchemaRef, Vec<String>)>> {
        let source = self.create_listing_source(ctx, info).await?;
        let partitions = source
            .config()
            .schema
            .table_partition_cols()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        Ok(Some((source.schema(), partitions)))
    }

    fn parse_partition_value(
        &self,
        value: &str,
        field: &Field,
        time_zone: Option<&str>,
    ) -> Result<Option<datafusion_common::ScalarValue>> {
        Ok(Some(crate::listing::partition::parse_partition_value(
            value, field, time_zone,
        )?))
    }

    fn supports_registered_partitions(&self) -> bool {
        true
    }

    async fn create_partitioned_source(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
        partitions: Vec<RegisteredPartition>,
    ) -> Result<Arc<dyn TableSource>> {
        if boolean_option(
            "recursiveFileLookup",
            read_option(&info.options, "recursiveFileLookup"),
            false,
        )? {
            return plan_err!("recursiveFileLookup is not supported for a partitioned table");
        }
        let schema = info.schema.ok_or_else(|| {
            datafusion_common::plan_datafusion_err!("missing registered file table schema")
        })?;
        let (fields, file_schema) =
            get_partition_columns_and_file_schema(&schema, info.partition_by)?;
        let partition_time_zone = read_option(&info.options, "timeZone").map(str::to_owned);
        let mut read_format = T::read(ctx, info.options)?;
        let sampling =
            read_format.configure_schema_inference(ctx, false, info.read_case_sensitive)?;
        let path_glob_filter = read_format
            .path_glob_filter()
            .map(PathGlobFilter::parse)
            .transpose()?;
        let paths = partitions
            .into_iter()
            .map(|p| {
                let location = p.location.ok_or_else(|| {
                    datafusion_common::plan_datafusion_err!(
                        "catalog partition is missing its storage location"
                    )
                })?;
                let url = crate::parse_absolute_directory_url(&location).ok_or_else(|| {
                    datafusion_common::plan_datafusion_err!(
                        "invalid catalog partition location: {location}"
                    )
                })?;
                Ok((ListingTableUrl::try_new(url, None)?.into(), Some(p.values)))
            })
            .collect::<Result<_>>()?;
        let source = ListingTableSource::try_new(ListingTableSourceConfig {
            table_paths: paths,
            recursive_file_lookup: false,
            base_path: None,
            output_projection: None,
            schema: nullable_listing_table_schema(&file_schema, fields),
            constraints: info.constraints,
            file_sort_order: vec![info.sort_order],
            collect_stat: ctx.config().collect_statistics(),
            target_partitions: ctx.config().target_partitions(),
            read_format: Arc::new(read_format),
            path_glob_filter,
            partition_directories_only: false,
            partition_time_zone,
            compression: CompressionTypeVariant::UNCOMPRESSED,
        })?
        .with_registered_read(RegisteredReadOptions {
            sampling,
            format: T::name(),
            case_sensitive: info.read_case_sensitive,
        });
        Ok(Arc::new(source))
    }

    async fn create_writer(&self, ctx: &dyn Session, info: SinkInfo) -> Result<LogicalPlan> {
        let Some(path) = find_path_in_options(&info.options) else {
            return plan_err!("missing path in listing table options");
        };
        let SinkInfo {
            input,
            mode,
            partition_by,
            bucket_by,
            sort_order,
            cluster_by: _,
            options,
            lakehouse_table,
            sql_insert: _,
            metadata_only: _,
            identity_columns_to_track: _,
            delta_append_predicate: _,
            snapshot_pins: _,
            overwrite_static_partition,
            catalog_commit,
        } = info;
        let catalog_managed = lakehouse_table.is_some();
        if bucket_by.is_some() {
            return not_impl_err!("bucketing for writing listing data source");
        }
        if partition_by.iter().any(|field| field.transform.is_some()) {
            return not_impl_err!("partition transforms for writing listing data source");
        }
        let url = if catalog_managed || catalog_commit.is_some() {
            resolve_catalog_writer_url(path.clone())?
        } else {
            resolve_listing_writer_url(path.clone())?
        };
        // TODO: Support CTAS destination checks with vended credentials. These checks
        // run before table creation, so a new Glue table still needs ambient S3 list access.
        match mode {
            SinkMode::ErrorIfExists => {
                if (!catalog_managed && listing_target_exists(ctx, &url).await?)
                    || (catalog_managed && listing_target_nonempty(ctx, &url).await?)
                {
                    return plan_err!("listing table path already exists: {path}");
                }
            }
            SinkMode::IgnoreIfExists => {
                if listing_target_exists(ctx, &url).await? {
                    return LogicalPlanBuilder::empty(false).build();
                }
            }
            SinkMode::Append
            | SinkMode::Overwrite
            | SinkMode::OverwritePartitions
            | SinkMode::ReplaceTableDefinition(_) => {}
            mode => return not_impl_err!("unsupported sink mode for listing table: {mode:?}"),
        }
        let catalog_table_layers = catalog_commit.as_ref().map(|commit| {
            if commit.is_existing_table {
                options
                    .iter()
                    .filter(|layer| matches!(layer, OptionLayer::TablePropertyList { .. }))
                    .cloned()
                    .collect::<Vec<_>>()
            } else {
                // When creating or replacing a table, write options are persisted as
                // table properties, so validate the proposed table options before publish.
                options.clone()
            }
        });
        let proposed_table_layers =
            (catalog_commit.is_none() && catalog_managed).then(|| options.clone());
        let partition_time_zone = read_option(&options, "timeZone").map(str::to_owned);
        if !partition_by.is_empty()
            && let Some(zone) = &partition_time_zone
        {
            SparkTimeZone::parse(zone).map_err(|e| plan_datafusion_err!("{e}"))?;
        }
        let write_format = T::write(ctx, options)?;
        let overwrite = match mode {
            SinkMode::ErrorIfExists | SinkMode::IgnoreIfExists | SinkMode::Append => {
                FileWriteOverwriteMode::None
            }
            SinkMode::Overwrite => {
                if overwrite_static_partition.is_empty() {
                    FileWriteOverwriteMode::Full
                } else {
                    let prefix = overwrite_static_partition.into_iter().try_fold(
                        object_store::path::Path::default(),
                        |acc, (col, val)| {
                            let escaped = escape_path_name(&val);
                            append_partition_directory(acc, &col, &escaped)
                        },
                    )?;
                    FileWriteOverwriteMode::Static { prefix }
                }
            }
            SinkMode::OverwritePartitions => {
                if partition_by.is_empty() {
                    FileWriteOverwriteMode::Full
                } else {
                    FileWriteOverwriteMode::Dynamic
                }
            }
            SinkMode::ReplaceTableDefinition(_) => FileWriteOverwriteMode::Full,
            mode => return not_impl_err!("unsupported sink mode for listing table: {mode:?}"),
        };
        let mut catalog_commit = catalog_commit;
        let write_options = write_format.catalog_write_options();
        if let Some(commit) = catalog_commit.as_mut() {
            if let Some(table_layers) = catalog_table_layers {
                commit.path_glob_filter = extract_table_path_glob_filter(&table_layers);
                if !write_options.is_empty() {
                    let has_explicit_compression = table_layers.iter().any(|layer| match layer {
                        OptionLayer::TablePropertyList { items } => items.iter().any(|(k, _)| {
                            k.eq_ignore_ascii_case("option.compression")
                                || k.eq_ignore_ascii_case("option.codec")
                        }),
                        OptionLayer::OptionList { items } if !commit.is_existing_table => {
                            items.iter().any(|(k, _)| {
                                k.eq_ignore_ascii_case("compression")
                                    || k.eq_ignore_ascii_case("codec")
                            })
                        }
                        _ => false,
                    });
                    let mut table_options = T::catalog_table_options(ctx, table_layers)?;
                    if !has_explicit_compression {
                        table_options.retain(|(k, _)| !k.eq_ignore_ascii_case("compression"));
                    }
                    if !commit.is_existing_table {
                        validate_format_partition_options(
                            T::name(),
                            &[],
                            &table_options,
                            &write_options,
                        )?;
                    }
                    commit.table_options = table_options;
                }
            }
            commit.write_options = write_options;
        } else if let Some(proposed_layers) = proposed_table_layers
            && !write_options.is_empty()
        {
            let table_options = T::catalog_table_options(ctx, proposed_layers)?;
            validate_format_partition_options(T::name(), &[], &table_options, &write_options)?;
        }
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(FileWriteNode::new(
                Arc::new(input),
                FileWriteOptions {
                    format: Arc::new(write_format),
                    partition_time_zone,
                    url,
                    overwrite,
                    catalog_commit,
                    partition_by,
                    sort_by: sort_order,
                },
            )),
        }))
    }
}

fn extract_table_path_glob_filter(layers: &[OptionLayer]) -> Option<String> {
    let mut filter = None;
    for layer in layers {
        let OptionLayer::TablePropertyList { items } = layer else {
            continue;
        };
        for (key, value) in items {
            if key.eq_ignore_ascii_case("option.pathGlobFilter")
                || key.eq_ignore_ascii_case("option.path_glob_filter")
            {
                filter = (!value.is_empty()).then(|| value.clone());
            }
        }
    }
    filter
}

async fn listing_target_exists(ctx: &dyn Session, url: &Url) -> Result<bool> {
    // For file systems, treat the target as existing even if it is an empty directory.
    if url.scheme() == "file"
        && let Ok(path) = url.to_file_path()
        && path.exists()
    {
        return Ok(true);
    }
    listing_target_nonempty(ctx, url).await
}

async fn listing_target_nonempty(ctx: &dyn Session, url: &Url) -> Result<bool> {
    let path = ListingTableUrl::try_new(url.clone(), None)?;
    let store = ctx.runtime_env().object_store(&path)?;
    Ok(store.list(Some(path.prefix())).try_next().await?.is_some())
}

/// Builds a listing [`TableSchema`] whose file columns and partition columns
/// are recursively nullable, preserving schema metadata and Arrow container invariants.
pub(super) fn nullable_listing_table_schema(
    file_schema: &Schema,
    partition_fields: Vec<FieldRef>,
) -> TableSchema {
    let file_schema = Arc::new(nullable_query_schema(file_schema));
    let partition_fields: Vec<_> = partition_fields
        .into_iter()
        .map(|field| Arc::new(nullable_query_field(field.as_ref())))
        .collect();
    TableSchema::builder(file_schema)
        .with_table_partition_cols(partition_fields)
        .build()
}

const WRITE_TIMESTAMP_LTZ_DEFAULT: &str = "yyyy-MM-dd'T'HH:mm:ss[.SSS][XXXXX]";
const WRITE_TIMESTAMP_NTZ_DEFAULT: &str = "yyyy-MM-dd'T'HH:mm:ss[.SSS]";
const WRITE_DATE_DEFAULT: &str = "yyyy-MM-dd";
const SPARK_DEFAULT_TIME_PATTERN: &str = "HH:mm:ss";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum TextTemporalPhysicalEncoding {
    #[default]
    Csv,
    Json,
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct TextTemporalReadOptions<'a> {
    pub time_zone: Option<&'a str>,
    pub date_format: Option<&'a str>,
    pub timestamp_format: Option<&'a str>,
    pub timestamp_ntz_format: Option<&'a str>,
    pub time_format: Option<&'a str>,
    pub is_try: bool,
    pub encoding: TextTemporalPhysicalEncoding,
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct TextTemporalWriteOptions<'a> {
    pub time_zone: Option<&'a str>,
    pub date_format: Option<&'a str>,
    pub timestamp_format: Option<&'a str>,
    pub timestamp_ntz_format: Option<&'a str>,
    pub time_format: Option<&'a str>,
}

pub(crate) fn validate_text_format_timezone_option(time_zone: Option<&str>) -> Result<()> {
    if let Some(tz) = time_zone {
        SparkTimeZone::parse(tz).map_err(|e| plan_datafusion_err!("{e}"))?;
    }
    Ok(())
}

#[derive(Default)]
struct ProjectedTemporalCategories {
    has_date: bool,
    has_timestamp_ltz: bool,
    has_timestamp_ntz: bool,
    has_time: bool,
}

impl ProjectedTemporalCategories {
    fn record(&mut self, data_type: &DataType) {
        match data_type {
            DataType::Date32 | DataType::Date64 => self.has_date = true,
            DataType::Timestamp(_, Some(_)) => self.has_timestamp_ltz = true,
            DataType::Timestamp(_, None) => self.has_timestamp_ntz = true,
            DataType::Time32(_) | DataType::Time64(_) => self.has_time = true,
            DataType::Struct(fields) => {
                for f in fields {
                    self.record(f.data_type());
                }
            }
            DataType::List(f)
            | DataType::LargeList(f)
            | DataType::FixedSizeList(f, _)
            | DataType::ListView(f)
            | DataType::LargeListView(f) => self.record(f.data_type()),
            DataType::Map(entries, _) => self.record(entries.data_type()),
            DataType::Dictionary(_, v) => self.record(v),
            DataType::RunEndEncoded(_, values) => self.record(values.data_type()),
            DataType::Union(fields, _) => {
                for (_, f) in fields.iter() {
                    self.record(f.data_type());
                }
            }
            _ => {}
        }
    }
}

fn validate_projected_text_temporal_read_options(
    options: TextTemporalReadOptions<'_>,
    categories: &ProjectedTemporalCategories,
) -> Result<()> {
    validate_text_format_timezone_option(options.time_zone)?;
    if categories.has_date
        && let Some(fmt) = options.date_format
    {
        DateTimeFormat::for_parsing(fmt)?;
    }
    if categories.has_timestamp_ltz
        && let Some(fmt) = options.timestamp_format
    {
        DateTimeFormat::for_parsing(fmt)?;
    }
    if categories.has_timestamp_ntz
        && let Some(fmt) = options.timestamp_ntz_format
    {
        DateTimeFormat::for_parsing(fmt)?;
    }
    if categories.has_time
        && let Some(fmt) = options.time_format
    {
        DateTimeFormat::for_time_parsing(fmt)?;
    }
    Ok(())
}

pub(crate) fn validate_text_temporal_write_options(
    options: TextTemporalWriteOptions<'_>,
) -> Result<()> {
    validate_text_format_timezone_option(options.time_zone)?;
    if let Some(fmt) = options.date_format {
        DateTimeFormat::for_formatting(fmt)?;
    }
    if let Some(fmt) = options.timestamp_format {
        DateTimeFormat::for_formatting(fmt)?;
    }
    if let Some(fmt) = options.timestamp_ntz_format {
        DateTimeFormat::for_formatting(fmt)?;
    }
    if let Some(fmt) = options.time_format {
        DateTimeFormat::for_time_formatting(fmt)?;
    }
    Ok(())
}

fn contains_temporal_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::Timestamp(_, _)
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_) => true,
        DataType::Struct(fields) => fields.iter().any(|f| contains_temporal_type(f.data_type())),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => contains_temporal_type(f.data_type()),
        DataType::Map(entries, _) => contains_temporal_type(entries.data_type()),
        DataType::Dictionary(_, v) => contains_temporal_type(v),
        DataType::RunEndEncoded(_, values) => contains_temporal_type(values.data_type()),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| contains_temporal_type(f.data_type())),
        _ => false,
    }
}

fn unwrap_encoded_leaf_type(data_type: &DataType) -> &DataType {
    match data_type {
        DataType::Dictionary(_, v) => unwrap_encoded_leaf_type(v),
        DataType::RunEndEncoded(_, values) => unwrap_encoded_leaf_type(values.data_type()),
        other => other,
    }
}

fn rewrite_text_temporal_field(
    field: &FieldRef,
    encoding: TextTemporalPhysicalEncoding,
    is_try: bool,
    is_map_key: bool,
) -> FieldRef {
    if !contains_temporal_type(field.data_type()) {
        return Arc::clone(field);
    }
    let leaf_dt = unwrap_encoded_leaf_type(field.data_type());
    if encoding == TextTemporalPhysicalEncoding::Json && !is_map_key {
        match leaf_dt {
            DataType::Timestamp(_, Some(_)) => {
                let mut metadata = field.metadata().clone();
                let tag = if is_try {
                    SAIL_JSON_TEMPORAL_LTZ
                } else {
                    SAIL_JSON_TEMPORAL_LTZ_STRICT
                };
                metadata.insert(SAIL_JSON_TEMPORAL_METADATA_KEY.to_string(), tag.to_string());
                return Arc::new(
                    Field::new(
                        field.name(),
                        json_temporal_ltz_data_type(),
                        field.is_nullable() || is_try,
                    )
                    .with_metadata(metadata),
                );
            }
            DataType::Timestamp(_, None)
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_) => {
                let mut metadata = field.metadata().clone();
                let tag = if is_try {
                    SAIL_JSON_TEMPORAL_STRING
                } else {
                    SAIL_JSON_TEMPORAL_STRING_STRICT
                };
                metadata.insert(SAIL_JSON_TEMPORAL_METADATA_KEY.to_string(), tag.to_string());
                return Arc::new(
                    Field::new(field.name(), DataType::Utf8, field.is_nullable() || is_try)
                        .with_metadata(metadata),
                );
            }
            _ => {}
        }
    }
    let new_dt = rewrite_text_temporal_data_type(field.data_type(), encoding, is_try);
    if &new_dt == field.data_type() {
        Arc::clone(field)
    } else {
        Arc::new(field.as_ref().clone().with_data_type(new_dt))
    }
}

fn rewrite_text_temporal_data_type(
    data_type: &DataType,
    encoding: TextTemporalPhysicalEncoding,
    is_try: bool,
) -> DataType {
    if !contains_temporal_type(data_type) {
        return data_type.clone();
    }
    match data_type {
        DataType::Timestamp(_, _)
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_) => DataType::Utf8,
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| rewrite_text_temporal_field(f, encoding, is_try, false))
                .collect(),
        ),
        DataType::List(f) | DataType::FixedSizeList(f, _) | DataType::ListView(f) => {
            DataType::List(rewrite_text_temporal_field(f, encoding, is_try, false))
        }
        DataType::LargeList(f) | DataType::LargeListView(f) => {
            DataType::LargeList(rewrite_text_temporal_field(f, encoding, is_try, false))
        }
        DataType::Map(entries, sorted) => {
            let (new_entries, key_is_temporal) = match entries.data_type() {
                DataType::Struct(fields) if fields.len() == 2 => {
                    let (Some(k), Some(v)) = (fields.first(), fields.get(1)) else {
                        return data_type.clone();
                    };
                    let key_is_temporal = contains_temporal_type(k.data_type());
                    let new_k = rewrite_text_temporal_field(k, encoding, is_try, true);
                    let new_v = rewrite_text_temporal_field(v, encoding, is_try, false);
                    let new_struct = DataType::Struct(Fields::from(vec![new_k, new_v]));
                    (
                        Arc::new(entries.as_ref().clone().with_data_type(new_struct)),
                        key_is_temporal,
                    )
                }
                _ => (
                    rewrite_text_temporal_field(entries, encoding, is_try, false),
                    false,
                ),
            };
            DataType::Map(new_entries, if key_is_temporal { false } else { *sorted })
        }
        DataType::Dictionary(_, v) => rewrite_text_temporal_data_type(v, encoding, is_try),
        DataType::RunEndEncoded(_, values) => {
            rewrite_text_temporal_data_type(values.data_type(), encoding, is_try)
        }
        DataType::Union(fields, mode) => DataType::Union(
            fields
                .iter()
                .map(|(id, f)| (id, rewrite_text_temporal_field(f, encoding, is_try, false)))
                .collect(),
            *mode,
        ),
        other => other.clone(),
    }
}

fn build_disambiguated_df_schema(schema: &Schema) -> Result<(DFSchema, Vec<String>)> {
    let mut seen = HashSet::with_capacity(schema.fields().len());
    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut col_names = Vec::with_capacity(schema.fields().len());
    for (idx, field) in schema.fields().iter().enumerate() {
        let mut name = field.name().clone();
        if !seen.insert(name.clone()) {
            name = format!("__sail_col_{idx}");
            while !seen.insert(name.clone()) {
                name.push('_');
            }
        }
        col_names.push(name.clone());
        fields.push(Arc::new(field.as_ref().clone().with_name(name)));
    }
    let df_schema = DFSchema::from_unqualified_fields(fields.into(), schema.metadata().clone())?;
    Ok((df_schema, col_names))
}

struct ResolvedReadTemporalOptions<'a> {
    tz_id: Arc<str>,
    date_format: Option<&'a str>,
    timestamp_format: Option<&'a str>,
    timestamp_ntz_format: Option<&'a str>,
    time_format: Option<&'a str>,
    is_try: bool,
}

fn build_read_temporal_expr(
    value: Expr,
    actual_field: &FieldRef,
    target_field: &FieldRef,
    df_schema: &DFSchema,
    opts: &ResolvedReadTemporalOptions<'_>,
    depth: usize,
) -> Result<Option<Expr>> {
    if !contains_temporal_type(target_field.data_type())
        || actual_field.data_type() == target_field.data_type()
    {
        return Ok(None);
    }

    match target_field.data_type() {
        DataType::Date32 => {
            let udf = Date::from_parts(
                opts.is_try,
                Some(Arc::clone(&opts.tz_id)),
                !opts.is_try,
                target_field.is_nullable(),
                opts.is_try,
            )
            .with_structured_mode(true);
            let args = match opts.date_format {
                Some(fmt) => vec![value, lit(fmt)],
                None => vec![value],
            };
            Ok(Some(ScalarUDF::from(udf).call(args)))
        }
        DataType::Date64 => {
            let udf = Date::from_parts(
                opts.is_try,
                Some(Arc::clone(&opts.tz_id)),
                !opts.is_try,
                target_field.is_nullable(),
                opts.is_try,
            )
            .with_structured_mode(true);
            let args = match opts.date_format {
                Some(fmt) => vec![value, lit(fmt)],
                None => vec![value],
            };
            let date32_expr = ScalarUDF::from(udf).call(args);
            Ok(Some(cast(date32_expr, DataType::Date64)))
        }
        DataType::Timestamp(target_unit, Some(target_tz)) => {
            let make_ltz_udf = || -> Result<Timestamp> {
                Ok(
                    Timestamp::try_new(Some(Arc::clone(&opts.tz_id)), !opts.is_try, opts.is_try)?
                        .with_is_ltz(true)
                        .with_target_unit(*target_unit)
                        .with_force_nullable(target_field.is_nullable())
                        .with_structured_mode(true),
                )
            };
            let mut ts_expr = if is_json_temporal_ltz_field(actual_field.as_ref()) {
                let s_expr = get_field().call(vec![value.clone(), lit("s")]);
                let epoch_expr = get_field().call(vec![value, lit("epoch_s")]);
                let str_args = match opts.timestamp_format {
                    Some(fmt) => vec![s_expr, lit(fmt)],
                    None => vec![s_expr],
                };
                let parsed_str = ScalarUDF::from(make_ltz_udf()?).call(str_args);
                let parsed_epoch = ScalarUDF::from(make_ltz_udf()?).call(vec![epoch_expr.clone()]);
                when(epoch_expr.is_not_null(), parsed_epoch).otherwise(parsed_str)?
            } else {
                let args = match opts.timestamp_format {
                    Some(fmt) => vec![value, lit(fmt)],
                    None => vec![value],
                };
                ScalarUDF::from(make_ltz_udf()?).call(args)
            };
            if target_tz.as_ref() != "UTC" {
                ts_expr = cast(
                    ts_expr,
                    DataType::Timestamp(*target_unit, Some(Arc::clone(target_tz))),
                );
            }
            Ok(Some(ts_expr))
        }
        DataType::Timestamp(target_unit, None) => {
            let ntz_udf = Timestamp::try_new(None, !opts.is_try, opts.is_try)?
                .with_is_ltz(false)
                .with_target_unit(*target_unit)
                .with_force_nullable(target_field.is_nullable())
                .with_structured_mode(true);
            let args = match opts.timestamp_ntz_format {
                Some(fmt) => vec![value, lit(fmt)],
                None => vec![value],
            };
            Ok(Some(ScalarUDF::from(ntz_udf).call(args)))
        }
        DataType::Time32(_) | DataType::Time64(_) => {
            let precision = time_precision_for_data_type(target_field.data_type()).unwrap_or(6);
            let expr = if let Some(fmt) = opts.time_format {
                let parsed_us = ScalarUDF::from(Time::new(opts.is_try)).call(vec![value, lit(fmt)]);
                if precision == 6 {
                    parsed_us
                } else {
                    ScalarUDF::from(Time::new_cast(
                        !opts.is_try,
                        Some(Arc::clone(&opts.tz_id)),
                        precision,
                        opts.is_try,
                    ))
                    .call(vec![parsed_us])
                }
            } else {
                ScalarUDF::from(Time::new_cast(
                    !opts.is_try,
                    Some(Arc::clone(&opts.tz_id)),
                    precision,
                    opts.is_try,
                ))
                .call(vec![value])
            };
            Ok(Some(expr))
        }
        DataType::Struct(target_fields) => {
            let DataType::Struct(actual_fields) = actual_field.data_type() else {
                return datafusion_common::internal_err!(
                    "expected struct physical scan field for {}, got {}",
                    target_field.name(),
                    actual_field.data_type()
                );
            };
            if actual_fields.len() != target_fields.len() {
                return datafusion_common::internal_err!(
                    "struct field count mismatch for {}: {} vs {}",
                    target_field.name(),
                    actual_fields.len(),
                    target_fields.len()
                );
            }
            let mut changed = false;
            let mut children = Vec::with_capacity(target_fields.len());
            for (act_child, tgt_child) in actual_fields.iter().zip(target_fields.iter()) {
                let child_expr = get_field().call(vec![value.clone(), lit(act_child.name())]);
                let rewritten = build_read_temporal_expr(
                    child_expr.clone(),
                    act_child,
                    tgt_child,
                    df_schema,
                    opts,
                    depth + 1,
                )?;
                changed |= rewritten.is_some();
                children.push(rewritten.unwrap_or(child_expr));
            }
            if !changed {
                return Ok(None);
            }
            let names = target_fields.iter().map(|f| f.name().clone()).collect();
            let rebuilt = ScalarUDF::from(StructFromFields::new(names)).call(children);
            let expr = if actual_field.is_nullable() || target_field.is_nullable() {
                let rebuilt_dt = rebuilt.get_type(df_schema)?;
                when(
                    value.is_null(),
                    lit(ScalarValue::try_new_null(&rebuilt_dt)?),
                )
                .otherwise(rebuilt)?
            } else {
                rebuilt
            };
            Ok(Some(expr))
        }
        DataType::List(target_elem)
        | DataType::LargeList(target_elem)
        | DataType::FixedSizeList(target_elem, _)
        | DataType::ListView(target_elem)
        | DataType::LargeListView(target_elem) => {
            let (DataType::List(actual_elem)
            | DataType::LargeList(actual_elem)
            | DataType::FixedSizeList(actual_elem, _)
            | DataType::ListView(actual_elem)
            | DataType::LargeListView(actual_elem)) = actual_field.data_type()
            else {
                return datafusion_common::internal_err!(
                    "expected list physical scan field for {}, got {}",
                    target_field.name(),
                    actual_field.data_type()
                );
            };
            let param = format!("__sail_scan_elem_{depth}");
            let var = Expr::LambdaVariable(LambdaVariable::new(
                param.clone(),
                Some(Arc::clone(actual_elem)),
            ));
            let Some(body) = build_read_temporal_expr(
                var,
                actual_elem,
                target_elem,
                df_schema,
                opts,
                depth + 1,
            )?
            else {
                return Ok(None);
            };
            let list_input = match actual_field.data_type() {
                DataType::FixedSizeList(_, _) | DataType::ListView(_) => {
                    cast(value, DataType::List(Arc::clone(actual_elem)))
                }
                DataType::LargeListView(_) => {
                    cast(value, DataType::LargeList(Arc::clone(actual_elem)))
                }
                _ => value,
            };
            let transformed = Expr::HigherOrderFunction(HigherOrderFunction::new(
                Arc::new(HigherOrderUDF::new_from_impl(ArrayTransform::new())),
                vec![list_input, lambda([param], body)],
            ));
            let out_dt = transformed.get_type(df_schema)?;
            if matches!(
                target_field.data_type(),
                DataType::FixedSizeList(..) | DataType::ListView(..) | DataType::LargeListView(..)
            ) && datafusion::arrow::compute::can_cast_types(&out_dt, target_field.data_type())
            {
                Ok(Some(cast(transformed, target_field.data_type().clone())))
            } else {
                Ok(Some(transformed))
            }
        }
        DataType::Map(target_entries, _) => {
            let DataType::Map(actual_entries, _) = actual_field.data_type() else {
                return datafusion_common::internal_err!(
                    "expected map physical scan field for {}, got {}",
                    target_field.name(),
                    actual_field.data_type()
                );
            };
            let (DataType::Struct(actual_kv), DataType::Struct(target_kv)) =
                (actual_entries.data_type(), target_entries.data_type())
            else {
                return datafusion_common::internal_err!("map entries must be struct");
            };
            let (Some(act_k), Some(act_v), Some(tgt_k), Some(tgt_v)) = (
                actual_kv.first(),
                actual_kv.get(1),
                target_kv.first(),
                target_kv.get(1),
            ) else {
                return datafusion_common::internal_err!("map entries must have key and value");
            };
            let mut map_expr = value;
            let mut changed = false;
            if contains_temporal_type(tgt_k.data_type()) {
                let k_param = format!("__sail_scan_mk_{depth}");
                let v_param = format!("__sail_scan_mv_unused_{depth}");
                let k_var = Expr::LambdaVariable(LambdaVariable::new(
                    k_param.clone(),
                    Some(Arc::clone(act_k)),
                ));
                if let Some(k_body) =
                    build_read_temporal_expr(k_var, act_k, tgt_k, df_schema, opts, depth + 1)?
                {
                    changed = true;
                    map_expr = Expr::HigherOrderFunction(HigherOrderFunction::new(
                        Arc::new(HigherOrderUDF::new_from_impl(TransformKeys::new(false))),
                        vec![map_expr, lambda([k_param, v_param], k_body)],
                    ));
                }
            }
            if contains_temporal_type(tgt_v.data_type()) {
                let k_param = format!("__sail_scan_mk_unused_{depth}");
                let v_param = format!("__sail_scan_mv_{depth}");
                let v_var = Expr::LambdaVariable(LambdaVariable::new(
                    v_param.clone(),
                    Some(Arc::clone(act_v)),
                ));
                if let Some(v_body) =
                    build_read_temporal_expr(v_var, act_v, tgt_v, df_schema, opts, depth + 1)?
                {
                    changed = true;
                    map_expr = Expr::HigherOrderFunction(HigherOrderFunction::new(
                        Arc::new(HigherOrderUDF::new_from_impl(TransformValues::new())),
                        vec![map_expr, lambda([k_param, v_param], v_body)],
                    ));
                }
            }
            if !changed {
                Ok(None)
            } else {
                Ok(Some(map_expr))
            }
        }
        DataType::Dictionary(_, inner_dt) => {
            let inner_target = Arc::new(
                Field::new(
                    target_field.name(),
                    inner_dt.as_ref().clone(),
                    target_field.is_nullable(),
                )
                .with_metadata(target_field.metadata().clone()),
            );
            let Some(parsed) = build_read_temporal_expr(
                value,
                actual_field,
                &inner_target,
                df_schema,
                opts,
                depth + 1,
            )?
            else {
                return Ok(None);
            };
            Ok(Some(cast(parsed, target_field.data_type().clone())))
        }
        DataType::RunEndEncoded(_, inner_field) => {
            let Some(parsed) = build_read_temporal_expr(
                value,
                actual_field,
                inner_field,
                df_schema,
                opts,
                depth + 1,
            )?
            else {
                return Ok(None);
            };
            Ok(Some(cast(parsed, target_field.data_type().clone())))
        }
        DataType::Union(target_fields, target_mode) => {
            let DataType::Union(actual_fields, _) = actual_field.data_type() else {
                return datafusion_common::internal_err!(
                    "expected union physical scan field for {}, got {}",
                    target_field.name(),
                    actual_field.data_type()
                );
            };
            if actual_fields.len() != target_fields.len() {
                return datafusion_common::internal_err!(
                    "union field count mismatch for {}: {} vs {}",
                    target_field.name(),
                    actual_fields.len(),
                    target_fields.len()
                );
            }
            let mut changed = false;
            let mut children = Vec::with_capacity(target_fields.len());
            for ((act_tid, act_child), (tgt_tid, tgt_child)) in
                actual_fields.iter().zip(target_fields.iter())
            {
                if act_tid != tgt_tid {
                    return datafusion_common::internal_err!(
                        "union type_id mismatch for {}: {act_tid} vs {tgt_tid}",
                        target_field.name()
                    );
                }
                let child_expr =
                    ScalarUDF::from(UnionExtractByTypeId::new(act_tid)).call(vec![value.clone()]);
                let rewritten = build_read_temporal_expr(
                    child_expr.clone(),
                    act_child,
                    tgt_child,
                    df_schema,
                    opts,
                    depth + 1,
                )?;
                changed |= rewritten.is_some();
                children.push(rewritten.unwrap_or(child_expr));
            }
            if !changed {
                return Ok(None);
            }
            let mut args = Vec::with_capacity(1 + children.len());
            args.push(value);
            args.extend(children);
            Ok(Some(
                ScalarUDF::from(UnionRebuild::new(DataType::Union(
                    target_fields.clone(),
                    *target_mode,
                )))
                .call(args),
            ))
        }
        _ => Ok(None),
    }
}

pub(crate) async fn scan_exec_with_text_temporal_options<R: ReadFormat>(
    read_format: &R,
    ctx: &dyn Session,
    mut input: ListingScanInput,
    options: TextTemporalReadOptions<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    validate_text_format_timezone_option(options.time_zone)?;
    let effective_tz_id: Arc<str> = Arc::from(
        options
            .time_zone
            .or_else(|| session_time_zone(ctx.config_options()))
            .unwrap_or("UTC"),
    );
    SparkTimeZone::parse(&effective_tz_id).map_err(|e| plan_datafusion_err!("{e}"))?;

    let logical_file_schema = Arc::clone(input.schema.file_schema());
    let num_file_cols = logical_file_schema.fields().len();
    let logical_table_schema = Arc::clone(input.schema.table_schema());
    let projected_logical_fields: Vec<(usize, FieldRef)> = match &input.projection {
        Some(indices) => indices
            .iter()
            .map(|&idx| {
                let field = logical_table_schema
                    .fields()
                    .get(idx)
                    .cloned()
                    .ok_or_else(|| {
                        datafusion_common::internal_datafusion_err!(
                            "projection index {idx} out of bounds for table schema"
                        )
                    })?;
                Ok((idx, field))
            })
            .collect::<Result<Vec<_>>>()?,
        None => logical_table_schema
            .fields()
            .iter()
            .cloned()
            .enumerate()
            .collect(),
    };

    let mut projected_categories = ProjectedTemporalCategories::default();
    for (orig_table_idx, field) in &projected_logical_fields {
        if *orig_table_idx < num_file_cols {
            projected_categories.record(field.data_type());
        }
    }
    validate_projected_text_temporal_read_options(options, &projected_categories)?;

    let mut physical_file_fields = Vec::with_capacity(num_file_cols);
    let mut utf8_file_cols = HashSet::new();
    let mut any_file_col_changed = false;

    for (idx, field) in logical_file_schema.fields().iter().enumerate() {
        let rewritten = rewrite_text_temporal_field(field, options.encoding, options.is_try, false);
        if rewritten.data_type() != field.data_type() {
            any_file_col_changed = true;
            utf8_file_cols.insert(idx);
        }
        physical_file_fields.push(rewritten);
    }

    if !any_file_col_changed {
        let config = read_format.scan(ctx, input).await?;
        return Ok(DataSourceExec::from_data_source(config));
    }

    if !utf8_file_cols.is_empty() && !input.output_ordering.is_empty() {
        let uses_utf8_sort_key = input.output_ordering.iter().any(|lex| {
            lex.iter().any(|sort_expr| {
                collect_columns(&sort_expr.expr)
                    .iter()
                    .any(|col| utf8_file_cols.contains(&col.index()))
            })
        });
        if uses_utf8_sort_key {
            input.output_ordering.clear();
        }
    }

    let partition_cols = input.schema.table_partition_cols().to_vec();
    let physical_file_schema = Arc::new(Schema::new_with_metadata(
        physical_file_fields,
        logical_file_schema.metadata().clone(),
    ));
    input.schema = TableSchema::builder(physical_file_schema)
        .with_table_partition_cols(partition_cols)
        .build();

    let exec = DataSourceExec::from_data_source(read_format.scan(ctx, input).await?);
    let exec_schema = exec.schema();
    if exec_schema.fields().len() != projected_logical_fields.len() {
        return datafusion_common::internal_err!(
            "projected scan schema length {} did not match expected {}",
            exec_schema.fields().len(),
            projected_logical_fields.len()
        );
    }

    let resolved_opts = ResolvedReadTemporalOptions {
        tz_id: Arc::clone(&effective_tz_id),
        date_format: options.date_format,
        timestamp_format: options.timestamp_format,
        timestamp_ntz_format: options.timestamp_ntz_format,
        time_format: options.time_format,
        is_try: options.is_try,
    };
    let (df_schema, col_names) = build_disambiguated_df_schema(exec_schema.as_ref())?;

    let mut proj_exprs = Vec::with_capacity(projected_logical_fields.len());
    let mut any_projected_changed = false;
    for (out_idx, (actual_field, (orig_table_idx, target_field))) in exec_schema
        .fields()
        .iter()
        .zip(projected_logical_fields.iter())
        .enumerate()
    {
        let col_expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new(actual_field.name(), out_idx));
        if *orig_table_idx >= num_file_cols || actual_field.data_type() == target_field.data_type()
        {
            proj_exprs.push((col_expr, target_field.name().clone()));
            continue;
        }
        let Some(col_name) = col_names.get(out_idx) else {
            return datafusion_common::internal_err!("missing column name at index {out_idx}");
        };
        let logical_col = Expr::Column(LogicalColumn::new_unqualified(col_name));
        let Some(logical_expr) = build_read_temporal_expr(
            logical_col,
            actual_field,
            target_field,
            &df_schema,
            &resolved_opts,
            0,
        )?
        else {
            proj_exprs.push((col_expr, target_field.name().clone()));
            continue;
        };
        any_projected_changed = true;
        let phys_expr = ctx.create_physical_expr(logical_expr, &df_schema)?;
        proj_exprs.push((phys_expr, target_field.name().clone()));
    }

    if !any_projected_changed {
        return Ok(exec);
    }
    Ok(Arc::new(ProjectionExec::try_new(proj_exprs, exec)?))
}

struct ResolvedWriteTemporalOptions<'a> {
    tz_id: Arc<str>,
    date_format: Option<&'a str>,
    timestamp_format: Option<&'a str>,
    timestamp_ntz_format: Option<&'a str>,
    time_format: Option<&'a str>,
}

fn build_write_temporal_expr(
    value: Expr,
    field: &FieldRef,
    df_schema: &DFSchema,
    opts: &ResolvedWriteTemporalOptions<'_>,
    depth: usize,
) -> Result<Option<Expr>> {
    if !contains_temporal_type(field.data_type()) {
        return Ok(None);
    }

    match field.data_type() {
        DataType::Timestamp(_, Some(_)) => {
            let pattern = opts.timestamp_format.unwrap_or(WRITE_TIMESTAMP_LTZ_DEFAULT);
            Ok(Some(
                ScalarUDF::from(DateFormat::new(Arc::clone(&opts.tz_id)))
                    .call(vec![value, lit(pattern)]),
            ))
        }
        DataType::Timestamp(_, None) => {
            let pattern = opts
                .timestamp_ntz_format
                .unwrap_or(WRITE_TIMESTAMP_NTZ_DEFAULT);
            Ok(Some(
                ScalarUDF::from(DateFormat::new(Arc::clone(&opts.tz_id)))
                    .call(vec![value, lit(pattern)]),
            ))
        }
        DataType::Date32 | DataType::Date64 => {
            let pattern = opts.date_format.unwrap_or(WRITE_DATE_DEFAULT);
            Ok(Some(
                ScalarUDF::from(DateFormat::new(Arc::clone(&opts.tz_id)))
                    .call(vec![value, lit(pattern)]),
            ))
        }
        DataType::Time32(_) | DataType::Time64(_) => {
            if let Some(pattern) = opts
                .time_format
                .filter(|&pattern| pattern != SPARK_DEFAULT_TIME_PATTERN)
            {
                Ok(Some(
                    ScalarUDF::from(DateFormat::new(Arc::clone(&opts.tz_id)))
                        .call(vec![value, lit(pattern)]),
                ))
            } else {
                // `ToUtf8` delegates to `sail_common_datafusion::display::ArrayFormatter`, which
                // uses `sail_common::datetime::format_iso::write_iso_wall_time` (`HH:mm:ss[.fffffffff]`
                // stripping trailing fractional zeros), matching Spark's `FractionTimeFormatter`.
                Ok(Some(
                    ScalarUDF::from(ToUtf8::new().with_timezone(Some(Arc::clone(&opts.tz_id))))
                        .call(vec![value]),
                ))
            }
        }
        DataType::Dictionary(_, inner_dt) => {
            let inner_field = Arc::new(
                Field::new(field.name(), inner_dt.as_ref().clone(), field.is_nullable())
                    .with_metadata(field.metadata().clone()),
            );
            match inner_dt.as_ref() {
                DataType::Timestamp(_, _)
                | DataType::Date32
                | DataType::Date64
                | DataType::Time32(_)
                | DataType::Time64(_) => {
                    build_write_temporal_expr(value, &inner_field, df_schema, opts, depth + 1)
                }
                _ => {
                    let unpacked = cast(value, inner_dt.as_ref().clone());
                    build_write_temporal_expr(unpacked, &inner_field, df_schema, opts, depth + 1)
                }
            }
        }
        DataType::RunEndEncoded(_, inner_field) => match inner_field.data_type() {
            DataType::Timestamp(_, _)
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_) => {
                build_write_temporal_expr(value, inner_field, df_schema, opts, depth + 1)
            }
            other => {
                let unpacked = cast(value, other.clone());
                build_write_temporal_expr(unpacked, inner_field, df_schema, opts, depth + 1)
            }
        },
        DataType::Struct(fields) => {
            let mut changed = false;
            let mut children = Vec::with_capacity(fields.len());
            for child_field in fields {
                let child_expr = get_field().call(vec![value.clone(), lit(child_field.name())]);
                let rewritten = build_write_temporal_expr(
                    child_expr.clone(),
                    child_field,
                    df_schema,
                    opts,
                    depth + 1,
                )?;
                changed |= rewritten.is_some();
                children.push(rewritten.unwrap_or(child_expr));
            }
            if !changed {
                return Ok(None);
            }
            let names = fields.iter().map(|f| f.name().clone()).collect();
            let rebuilt = ScalarUDF::from(StructFromFields::new(names)).call(children);
            if field.is_nullable() {
                let rebuilt_dt = rebuilt.get_type(df_schema)?;
                Ok(Some(
                    when(
                        value.is_null(),
                        lit(ScalarValue::try_new_null(&rebuilt_dt)?),
                    )
                    .otherwise(rebuilt)?,
                ))
            } else {
                Ok(Some(rebuilt))
            }
        }
        DataType::List(elem)
        | DataType::LargeList(elem)
        | DataType::FixedSizeList(elem, _)
        | DataType::ListView(elem)
        | DataType::LargeListView(elem) => {
            let param = format!("__sail_sink_elem_{depth}");
            let var =
                Expr::LambdaVariable(LambdaVariable::new(param.clone(), Some(Arc::clone(elem))));
            let Some(body) = build_write_temporal_expr(var, elem, df_schema, opts, depth + 1)?
            else {
                return Ok(None);
            };
            let list_input = match field.data_type() {
                DataType::FixedSizeList(_, _) | DataType::ListView(_) => {
                    cast(value, DataType::List(Arc::clone(elem)))
                }
                DataType::LargeListView(_) => cast(value, DataType::LargeList(Arc::clone(elem))),
                _ => value,
            };
            Ok(Some(Expr::HigherOrderFunction(HigherOrderFunction::new(
                Arc::new(HigherOrderUDF::new_from_impl(ArrayTransform::new())),
                vec![list_input, lambda([param], body)],
            ))))
        }
        DataType::Map(entries, _) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return datafusion_common::internal_err!("map entries must be struct");
            };
            let (Some(key_field), Some(val_field)) = (kv.first(), kv.get(1)) else {
                return datafusion_common::internal_err!("map entries must have key and value");
            };
            let mut map_expr = value;
            let mut changed = false;
            if contains_temporal_type(key_field.data_type()) {
                let k_param = format!("__sail_sink_mk_{depth}");
                let v_param = format!("__sail_sink_mv_unused_{depth}");
                let k_var = Expr::LambdaVariable(LambdaVariable::new(
                    k_param.clone(),
                    Some(Arc::clone(key_field)),
                ));
                if let Some(k_body) =
                    build_write_temporal_expr(k_var, key_field, df_schema, opts, depth + 1)?
                {
                    changed = true;
                    map_expr = Expr::HigherOrderFunction(HigherOrderFunction::new(
                        Arc::new(HigherOrderUDF::new_from_impl(TransformKeys::new(false))),
                        vec![map_expr, lambda([k_param, v_param], k_body)],
                    ));
                }
            }
            if contains_temporal_type(val_field.data_type()) {
                let k_param = format!("__sail_sink_mk_unused_{depth}");
                let v_param = format!("__sail_sink_mv_{depth}");
                let v_var = Expr::LambdaVariable(LambdaVariable::new(
                    v_param.clone(),
                    Some(Arc::clone(val_field)),
                ));
                if let Some(v_body) =
                    build_write_temporal_expr(v_var, val_field, df_schema, opts, depth + 1)?
                {
                    changed = true;
                    map_expr = Expr::HigherOrderFunction(HigherOrderFunction::new(
                        Arc::new(HigherOrderUDF::new_from_impl(TransformValues::new())),
                        vec![map_expr, lambda([k_param, v_param], v_body)],
                    ));
                }
            }
            if !changed {
                Ok(None)
            } else {
                Ok(Some(map_expr))
            }
        }
        DataType::Union(fields, _) => {
            let mut changed = false;
            let mut children = Vec::with_capacity(fields.len());
            for (tid, child_field) in fields.iter() {
                let child_expr =
                    ScalarUDF::from(UnionExtractByTypeId::new(tid)).call(vec![value.clone()]);
                let rewritten = build_write_temporal_expr(
                    child_expr.clone(),
                    child_field,
                    df_schema,
                    opts,
                    depth + 1,
                )?;
                changed |= rewritten.is_some();
                children.push(rewritten.unwrap_or(child_expr));
            }
            if !changed {
                return Ok(None);
            }
            let target_union = rewrite_text_temporal_data_type(
                field.data_type(),
                TextTemporalPhysicalEncoding::Csv,
                false,
            );
            let mut args = Vec::with_capacity(1 + children.len());
            args.push(value);
            args.extend(children);
            Ok(Some(
                ScalarUDF::from(UnionRebuild::new(target_union)).call(args),
            ))
        }
        _ => Ok(None),
    }
}

pub(crate) fn project_sink_with_text_temporal_options(
    ctx: &dyn Session,
    input: &mut ListingSinkInput,
    options: TextTemporalWriteOptions<'_>,
) -> Result<()> {
    validate_text_temporal_write_options(options)?;
    let effective_tz_id: Arc<str> = Arc::from(
        options
            .time_zone
            .or_else(|| session_time_zone(ctx.config_options()))
            .unwrap_or("UTC"),
    );
    SparkTimeZone::parse(&effective_tz_id).map_err(|e| plan_datafusion_err!("{e}"))?;

    let input_schema = input.input.schema();
    let has_non_partition_temporal = input_schema.fields().iter().any(|field| {
        let is_partition_col = input
            .sink
            .table_partition_cols
            .iter()
            .any(|(name, _)| name == field.name());
        !is_partition_col && contains_temporal_type(field.data_type())
    });
    if !has_non_partition_temporal {
        return Ok(());
    }

    let resolved_opts = ResolvedWriteTemporalOptions {
        tz_id: Arc::clone(&effective_tz_id),
        date_format: options.date_format,
        timestamp_format: options.timestamp_format,
        timestamp_ntz_format: options.timestamp_ntz_format,
        time_format: options.time_format,
    };
    let (df_schema, col_names) = build_disambiguated_df_schema(input_schema.as_ref())?;
    let mut proj_exprs = Vec::with_capacity(input_schema.fields().len());
    let mut any_changed = false;

    for (index, field) in input_schema.fields().iter().enumerate() {
        let col_expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), index));
        let is_partition_col = input
            .sink
            .table_partition_cols
            .iter()
            .any(|(name, _)| name == field.name());
        if is_partition_col || !contains_temporal_type(field.data_type()) {
            proj_exprs.push((col_expr, field.name().clone()));
            continue;
        }
        let Some(col_name) = col_names.get(index) else {
            return datafusion_common::internal_err!("missing column name at index {index}");
        };
        let logical_col = Expr::Column(LogicalColumn::new_unqualified(col_name));
        let Some(logical_expr) =
            build_write_temporal_expr(logical_col, field, &df_schema, &resolved_opts, 0)?
        else {
            proj_exprs.push((col_expr, field.name().clone()));
            continue;
        };
        any_changed = true;
        let phys_expr = ctx.create_physical_expr(logical_expr, &df_schema)?;
        proj_exprs.push((phys_expr, field.name().clone()));
    }

    if any_changed {
        let pre_proj_input = if let Some(sort_order) = input.sort_order.take() {
            Arc::new(OutputRequirementExec::new(
                Arc::clone(&input.input),
                Some(OrderingRequirements::from(sort_order)),
                Distribution::SinglePartition,
                None,
            )) as Arc<dyn ExecutionPlan>
        } else {
            Arc::clone(&input.input)
        };
        let projected_input: Arc<dyn ExecutionPlan> =
            Arc::new(ProjectionExec::try_new(proj_exprs, pre_proj_input)?);
        input.sink.output_schema = projected_input.schema();
        input.input = projected_input;
    }
    Ok(())
}

// Reconciles a user-specified schema's field names with the physical file schema
// case-insensitively, matching Spark's default `spark.sql.caseSensitive=false`.
pub(super) fn reconcile_schema_names_case_insensitive(
    schema: Schema,
    physical: &Schema,
    partitions: &[String],
) -> Result<Schema> {
    let mut fields = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let name = field.name();
        if partitions
            .iter()
            .any(|p| spark_case_insensitive_name_eq(p, name))
        {
            fields.push(Arc::clone(field));
            continue;
        }
        let mut matches = physical
            .fields()
            .iter()
            .filter(|f| spark_case_insensitive_name_eq(f.name(), name));
        let reconciled = match matches.next() {
            None => Arc::clone(field),
            Some(first) => {
                if let Some(second) = matches.next() {
                    let mut names = vec![first.name().as_str(), second.name().as_str()];
                    names.extend(matches.map(|f| f.name().as_str()));
                    return plan_err!(
                        "Ambiguous case-insensitive column match for `{name}`: [{}]",
                        names.join(", ")
                    );
                }
                if first.name() == name {
                    Arc::clone(field)
                } else {
                    Arc::new(field.as_ref().clone().with_name(first.name().as_str()))
                }
            }
        };
        fields.push(reconciled);
    }
    Ok(Schema::new_with_metadata(fields, schema.metadata().clone()))
}
