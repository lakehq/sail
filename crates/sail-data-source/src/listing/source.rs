// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::fmt::Debug;
use std::marker::PhantomData;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::datasource::physical_plan::FileSinkConfig;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::{
    Extension, LogicalPlan, LogicalPlanBuilder, ScalarUDF, TableSource,
};
use datafusion::physical_expr::expressions::{CastExpr, Column};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{
    LexRequirement, OrderingRequirements, Partitioning, PhysicalExpr, ScalarFunctionExpr,
};
use datafusion::physical_expr_common::sort_expr::LexOrdering;
use datafusion::physical_optimizer::output_requirements::OutputRequirementExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{Distribution, ExecutionPlan};
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{Result, Statistics, not_impl_err, plan_datafusion_err, plan_err};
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
use sail_function::scalar::conversion::to_string::ToUtf8;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::ContainerTemporalCast;
use url::Url;
use uuid::Uuid;

use crate::listing::catalog_commit::validate_format_partition_options;
use crate::listing::commit::FileWriteOverwriteMode;
use crate::listing::partition::{
    boolean_option, read_option, resolve_base_path, schema_names_match, split_discovered_partitions,
};
use crate::listing::partition_write::append_partition_directory;
use crate::listing::table::{ListingTableSource, ListingTableSourceConfig, RegisteredReadOptions};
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
            partition_time_zone: None,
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

pub(crate) fn validate_text_format_timezone_option(time_zone: Option<&str>) -> Result<()> {
    if let Some(tz) = time_zone {
        SparkTimeZone::parse(tz).map_err(|e| plan_datafusion_err!("{e}"))?;
    }
    Ok(())
}

fn rewrite_text_timezone_field(field: &FieldRef, arrow_tz: Option<&Arc<str>>) -> FieldRef {
    let new_dt = rewrite_text_timezone_data_type(field.data_type(), arrow_tz);
    if &new_dt == field.data_type() {
        Arc::clone(field)
    } else {
        Arc::new(field.as_ref().clone().with_data_type(new_dt))
    }
}

fn rewrite_text_timezone_data_type(data_type: &DataType, arrow_tz: Option<&Arc<str>>) -> DataType {
    match data_type {
        DataType::Timestamp(unit, Some(_)) => match arrow_tz {
            Some(tz) => DataType::Timestamp(*unit, Some(Arc::clone(tz))),
            None => DataType::Utf8,
        },
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| rewrite_text_timezone_field(f, arrow_tz))
                .collect(),
        ),
        DataType::List(f) => DataType::List(rewrite_text_timezone_field(f, arrow_tz)),
        DataType::LargeList(f) => DataType::LargeList(rewrite_text_timezone_field(f, arrow_tz)),
        DataType::FixedSizeList(f, size) => {
            DataType::FixedSizeList(rewrite_text_timezone_field(f, arrow_tz), *size)
        }
        DataType::ListView(f) => DataType::ListView(rewrite_text_timezone_field(f, arrow_tz)),
        DataType::LargeListView(f) => {
            DataType::LargeListView(rewrite_text_timezone_field(f, arrow_tz))
        }
        DataType::Map(entries, sorted) => {
            DataType::Map(rewrite_text_timezone_field(entries, arrow_tz), *sorted)
        }
        DataType::Dictionary(k, v) => DataType::Dictionary(
            k.clone(),
            Box::new(rewrite_text_timezone_data_type(v, arrow_tz)),
        ),
        DataType::RunEndEncoded(run_ends, values) => DataType::RunEndEncoded(
            Arc::clone(run_ends),
            rewrite_text_timezone_field(values, arrow_tz),
        ),
        DataType::Union(fields, mode) => DataType::Union(
            fields
                .iter()
                .map(|(id, f)| (id, rewrite_text_timezone_field(f, arrow_tz)))
                .collect(),
            *mode,
        ),
        other => other.clone(),
    }
}

pub(crate) async fn scan_exec_with_text_timezone<R: ReadFormat>(
    read_format: &R,
    ctx: &dyn Session,
    mut input: ListingScanInput,
    explicit_time_zone: Option<&str>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let effective_tz_id: Arc<str> = Arc::from(
        explicit_time_zone
            .or_else(|| session_time_zone(ctx.config_options()))
            .unwrap_or("UTC"),
    );
    let spark_tz =
        SparkTimeZone::parse(&effective_tz_id).map_err(|e| plan_datafusion_err!("{e}"))?;
    let arrow_tz = spark_tz
        .pyarrow_tz_label(&effective_tz_id)
        .map(|tz| Arc::<str>::from(tz.as_ref()));

    let logical_file_schema = Arc::clone(input.schema.file_schema());
    let num_file_cols = logical_file_schema.fields().len();
    let mut physical_file_fields = Vec::with_capacity(num_file_cols);
    let mut utf8_file_cols = HashSet::new();
    let mut any_file_col_changed = false;

    for (idx, field) in logical_file_schema.fields().iter().enumerate() {
        let rewritten = rewrite_text_timezone_field(field, arrow_tz.as_ref());
        if rewritten.data_type() != field.data_type() {
            any_file_col_changed = true;
            if arrow_tz.is_none() {
                utf8_file_cols.insert(idx);
            }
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
        any_projected_changed = true;
        let expr: Arc<dyn PhysicalExpr> = match target_field.data_type() {
            DataType::Timestamp(target_unit, Some(_)) => {
                if matches!(actual_field.data_type(), DataType::Timestamp(_, Some(_))) {
                    Arc::new(CastExpr::new(
                        col_expr,
                        target_field.data_type().clone(),
                        None,
                    ))
                } else {
                    let udf = Timestamp::try_new(Some(Arc::clone(&effective_tz_id)), false, true)?
                        .with_is_ltz(true)
                        .with_target_unit(*target_unit);
                    Arc::new(ScalarFunctionExpr::try_new(
                        Arc::new(ScalarUDF::from(udf)),
                        vec![col_expr],
                        &exec_schema,
                        Arc::clone(ctx.config().options()),
                    )?)
                }
            }
            target_dt => {
                if arrow_tz.is_some()
                    && datafusion::arrow::compute::can_cast_types(
                        actual_field.data_type(),
                        target_dt,
                    )
                {
                    Arc::new(CastExpr::new(col_expr, target_dt.clone(), None))
                } else {
                    let udf = ContainerTemporalCast::new(
                        Arc::clone(target_field),
                        Some(Arc::clone(&effective_tz_id)),
                        false,
                        true,
                        false,
                    );
                    Arc::new(ScalarFunctionExpr::try_new(
                        Arc::new(ScalarUDF::from(udf)),
                        vec![col_expr],
                        &exec_schema,
                        Arc::clone(ctx.config().options()),
                    )?)
                }
            }
        };
        proj_exprs.push((expr, target_field.name().clone()));
    }

    if !any_projected_changed {
        return Ok(exec);
    }
    Ok(Arc::new(ProjectionExec::try_new(proj_exprs, exec)?))
}

pub(crate) fn project_sink_with_text_timezone(
    ctx: &dyn Session,
    input: &mut ListingSinkInput,
    explicit_time_zone: Option<&str>,
) -> Result<()> {
    let effective_tz_id: Arc<str> = Arc::from(
        explicit_time_zone
            .or_else(|| session_time_zone(ctx.config_options()))
            .unwrap_or("UTC"),
    );
    let spark_tz =
        SparkTimeZone::parse(&effective_tz_id).map_err(|e| plan_datafusion_err!("{e}"))?;
    let arrow_tz = spark_tz
        .pyarrow_tz_label(&effective_tz_id)
        .map(|tz| Arc::<str>::from(tz.as_ref()));

    let input_schema = input.input.schema();
    let mut proj_exprs = Vec::with_capacity(input_schema.fields().len());
    let mut any_changed = false;

    for (index, field) in input_schema.fields().iter().enumerate() {
        let col_expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), index));
        let is_partition_col = input
            .sink
            .table_partition_cols
            .iter()
            .any(|(name, _)| name == field.name());
        if is_partition_col {
            proj_exprs.push((col_expr, field.name().clone()));
            continue;
        }
        let rewritten_field = rewrite_text_timezone_field(field, arrow_tz.as_ref());
        if rewritten_field.data_type() == field.data_type() {
            proj_exprs.push((col_expr, field.name().clone()));
            continue;
        }
        any_changed = true;
        let expr: Arc<dyn PhysicalExpr> = if arrow_tz.is_some()
            && datafusion::arrow::compute::can_cast_types(
                field.data_type(),
                rewritten_field.data_type(),
            ) {
            Arc::new(CastExpr::new(
                col_expr,
                rewritten_field.data_type().clone(),
                None,
            ))
        } else if matches!(field.data_type(), DataType::Timestamp(_, Some(_))) {
            let udf = ToUtf8::new().with_timezone(Some(Arc::clone(&effective_tz_id)));
            Arc::new(ScalarFunctionExpr::try_new(
                Arc::new(ScalarUDF::from(udf)),
                vec![col_expr],
                &input_schema,
                Arc::clone(ctx.config().options()),
            )?)
        } else {
            let utf8_target = rewrite_text_timezone_field(field, None);
            let udf = ContainerTemporalCast::new(
                utf8_target,
                Some(Arc::clone(&effective_tz_id)),
                input.partition_ansi_mode,
                false,
                false,
            );
            Arc::new(ScalarFunctionExpr::try_new(
                Arc::new(ScalarUDF::from(udf)),
                vec![col_expr],
                &input_schema,
                Arc::clone(ctx.config().options()),
            )?)
        };
        proj_exprs.push((expr, field.name().clone()));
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
