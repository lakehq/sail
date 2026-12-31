// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeSet, HashSet};
use std::sync::{Arc, LazyLock};

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::parquet_config::DFTimeUnit;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::config::TableParquetOptions;
use datafusion::datasource::file_format::ensure_unique_field_names;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::object_store::ObjectStoreUrl;
use datafusion::datasource::physical_plan::parquet::{
    Int96Coercer, transform_binary_to_string, transform_schema_to_view,
};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::cache::cache_manager::FileMetadataCache;
use datafusion::parquet::arrow::parquet_to_arrow_schema;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::union::UnionExec;
use datafusion_common::extensions::Extensions;
use futures::{StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use parquet::file::metadata::PageIndexPolicy;
use parquet::schema::types::Type as ParquetType;
use sail_cache::scope::{
    PageIndexCacheMode, ScopedParquetFileReaderFactory, fetch_scoped_parquet_metadata,
};
use sail_common_datafusion::scan::with_parquet_options;
use sail_common_datafusion::schema::{clear_metadata, mark_partially_present_fields_nullable};

use super::context::PlannerContext;
use super::metadata_predicate::{CheckpointPruningSpec, build_checkpoint_parquet_predicate};
use crate::checkpoint::legacy_int96_stats_paths;
use crate::datasource::create_object_store_url;
use crate::physical_plan::COL_LOG_VERSION;
use crate::spec::fields::{FIELD_NAME_PATH, FIELD_NAME_STATS, FIELD_NAME_STATS_PARSED};
use crate::spec::{
    CheckpointActionRow, delta_log_file_path, is_json_checkpoint_filename, parse_version_prefix,
};

/// The canonical Delta log file schema with proper Map types for fields like `partitionValues`.
///
/// JSON schema inference gives `partitionValues` as a Struct, which breaks `map_extract`.
/// By using this fixed schema for JSON-only log reads (when no parquet checkpoint exists),
/// we ensure consistent Map types regardless of whether a checkpoint is present.
static DELTA_LOG_FILE_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    #[expect(clippy::expect_used)]
    let action_type = DataType::try_from(&crate::spec::DataType::from(
        CheckpointActionRow::struct_type(),
    ))
    .expect("canonical checkpoint action schema should convert to Arrow");
    let DataType::Struct(fields) = action_type else {
        unreachable!("checkpoint action schema should be a struct")
    };
    Arc::new(Schema::new(fields))
});

fn recursively_nullable_field(field: &Field) -> Field {
    let data_type = match field.data_type() {
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| Arc::new(recursively_nullable_field(field)))
                .collect::<Fields>(),
        ),
        DataType::List(element) => DataType::List(Arc::new(recursively_nullable_field(element))),
        DataType::LargeList(element) => {
            DataType::LargeList(Arc::new(recursively_nullable_field(element)))
        }
        DataType::FixedSizeList(element, size) => {
            DataType::FixedSizeList(Arc::new(recursively_nullable_field(element)), *size)
        }
        DataType::Map(entries, sorted) => {
            let entries_type = match entries.data_type() {
                DataType::Struct(fields) if fields.len() == 2 => {
                    let key = Arc::clone(&fields[0]);
                    let value = Arc::new(recursively_nullable_field(&fields[1]));
                    DataType::Struct(Fields::from(vec![key, value]))
                }
                data_type => data_type.clone(),
            };
            DataType::Map(
                Arc::new(
                    Field::new(entries.name(), entries_type, false)
                        .with_metadata(entries.metadata().clone()),
                ),
                *sorted,
            )
        }
        data_type => data_type.clone(),
    };
    Field::new(field.name(), data_type, true).with_metadata(field.metadata().clone())
}

fn replay_scan_schema(checkpoint_schema: &Schema) -> Result<SchemaRef> {
    // Checkpoint schemas may omit null action fields and contain checkpoint-only parsed fields.
    // JSON tails must still be decoded with every canonical action field available.
    let checkpoint_schema = Schema::new_with_metadata(
        checkpoint_schema
            .fields()
            .iter()
            .map(|field| Arc::new(recursively_nullable_field(field)) as FieldRef)
            .collect::<Vec<_>>(),
        checkpoint_schema.metadata().clone(),
    );
    let replay_schema =
        Schema::try_merge([checkpoint_schema, DELTA_LOG_FILE_SCHEMA.as_ref().clone()])?;
    Ok(Arc::new(replay_schema))
}

#[derive(Debug, Clone, Default)]
pub struct LogScanOptions {
    /// Optional projection of top-level log columns (e.g. ["add", "remove", "metaData"]).
    ///
    /// When set, the scan will only read these columns plus any required partition columns.
    pub projection: Option<Vec<String>>,
    /// Optional pushdown predicate for checkpoint parquet scans.
    pub parquet_predicate: Option<Arc<dyn PhysicalExpr>>,
    /// Optional logical pruning specification that is compiled into a checkpoint Parquet
    /// pushdown predicate once the checkpoint schema is inferred.
    pub checkpoint_pruning: Option<CheckpointPruningSpec>,
    /// Whether the caller needs stats JSON and therefore may require `add.stats_parsed` fallback
    /// inspection on Parquet checkpoint and sidecar footers.
    pub inspect_stats_parsed: bool,
}

fn parse_log_version_prefix(filename: &str) -> Option<u64> {
    parse_version_prefix(filename)?.try_into().ok()
}

fn log_file_path(table_root_path: &Path, filename: &str) -> Path {
    // Object store paths are absolute for local filesystem stores in our setup (DataFusion uses
    // `ObjectStoreUrl::local_filesystem()`).
    delta_log_file_path(table_root_path, filename)
}

async fn head_many(
    store: &Arc<dyn ObjectStore>,
    table_root_path: &Path,
    files: &[String],
) -> Result<Vec<ObjectMeta>> {
    if files.is_empty() {
        return Ok(vec![]);
    }

    // Concurrency is intentionally bounded to avoid overwhelming object stores.
    let concurrency = std::cmp::min(64usize, files.len());
    stream::iter(files.iter().cloned())
        .map(|f| {
            let store = Arc::clone(store);
            let p = log_file_path(table_root_path, &f);
            async move {
                store.head(&p).await.map_err(|e| {
                    DataFusionError::External(Box::<dyn std::error::Error + Send + Sync>::from(e))
                })
            }
        })
        .buffer_unordered(concurrency)
        .try_collect::<Vec<_>>()
        .await
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/datasource-parquet/src/metadata.rs#L450-L509
fn promote_rle_to_dictionary_schema(metadata: &ParquetMetaData, schema: Schema) -> Schema {
    let schema_descr = metadata.file_metadata().schema_descr();
    let dict_cols: HashSet<String> = metadata
        .row_groups()
        .iter()
        .flat_map(|rg| {
            rg.columns()
                .iter()
                .enumerate()
                .filter_map(|(col_idx, col)| {
                    col.dictionary_page_offset()?;
                    let col_desc = schema_descr.columns().get(col_idx)?;
                    match col_desc.path().parts() {
                        [name] => Some(name.clone()),
                        _ => None,
                    }
                })
        })
        .collect();
    if dict_cols.is_empty() {
        return schema;
    }
    let promoted: Vec<_> = schema
        .fields()
        .iter()
        .map(|field| {
            if !dict_cols.contains(field.name()) {
                return Arc::clone(field);
            }
            let dict_value_type = match field.data_type() {
                DataType::Utf8 => Some(DataType::Utf8),
                DataType::LargeUtf8 => Some(DataType::LargeUtf8),
                DataType::Binary => Some(DataType::Binary),
                DataType::LargeBinary => Some(DataType::LargeBinary),
                _ => None,
            };
            dict_value_type.map_or_else(
                || Arc::clone(field),
                |value_type| {
                    Arc::new(
                        Field::new(
                            field.name(),
                            DataType::Dictionary(Box::new(DataType::Int32), Box::new(value_type)),
                            field.is_nullable(),
                        )
                        .with_metadata(field.metadata().clone()),
                    )
                },
            )
        })
        .collect();
    Schema::new_with_metadata(promoted, schema.metadata().clone())
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetAttributionText: Credit: https://github.com/apache/datafusion/blob/bdd86f1da39949d09e915ca46c95f32a253689db/datafusion/datasource-parquet/src/file_format.rs#L451-L549
// SPDX-SnippetAttributionText: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/datasource-parquet/src/metadata.rs#L435-L448
/// Infers the merged schema of Parquet checkpoint files and optionally inspects `add.stats_parsed`
/// fallback requirements in a single footer pass through the file metadata cache scoped to
/// `object_store_url` and `state`.
///
/// This mirrors `ParquetFormat::infer_schema()` at the DataFusion commit credited above, with the
/// default format options except the session's metadata size hint and coercing INT96 timestamps to
/// microseconds (matching `checkpoint/mod.rs` so far-dated Spark stats do not overflow nanoseconds).
/// It reads each footer once through [`fetch_scoped_parquet_metadata`] instead of the runtime's
/// unscoped file metadata cache, leaving page index loading to the scan.
async fn infer_parquet_checkpoint_schema(
    state: &dyn Session,
    store: &Arc<dyn ObjectStore>,
    object_store_url: &ObjectStoreUrl,
    file_metadata_cache: &Arc<FileMetadataCache>,
    objects: &[ObjectMeta],
    inspect_stats_parsed: bool,
) -> Result<(SchemaRef, ParquetCheckpointStatsInfo)> {
    let format = ParquetFormat::default()
        .with_metadata_size_hint(state.config_options().execution.parquet.metadata_size_hint)
        .with_coerce_int96(Some(DFTimeUnit::Microsecond));
    let coerce_int96 = format.coerce_int96().map(Into::into);
    let coerce_int96_tz = format
        .options()
        .global
        .coerce_int96_tz
        .as_ref()
        .map(|tz| Arc::<str>::from(tz.as_str()));
    let metadata_size_hint = format.metadata_size_hint();
    let enable_rle_to_dictionary = format.options().global.enable_rle_to_dictionary;

    let per_file: Vec<_> = futures::stream::iter(objects)
        .map(|object| {
            let coerce_int96_tz = coerce_int96_tz.clone();
            async move {
                let metadata = fetch_scoped_parquet_metadata(
                    store.as_ref(),
                    object_store_url,
                    state,
                    file_metadata_cache.as_ref(),
                    object,
                    metadata_size_hint,
                    Some(PageIndexPolicy::Skip),
                    None,
                )
                .await?;
                let file_metadata = metadata.file_metadata();
                let schema = parquet_to_arrow_schema(
                    file_metadata.schema_descr(),
                    file_metadata.key_value_metadata(),
                )?;
                let schema = coerce_int96
                    .as_ref()
                    .and_then(|time_unit| {
                        Int96Coercer::new(file_metadata.schema_descr(), &schema, time_unit)
                            .with_timezone(coerce_int96_tz)
                            .coerce()
                    })
                    .unwrap_or(schema);
                let schema = if enable_rle_to_dictionary {
                    promote_rle_to_dictionary_schema(&metadata, schema)
                } else {
                    schema
                };
                let (needs_fallback, legacy_paths) = if inspect_stats_parsed {
                    let needs_fallback =
                        parquet_file_needs_stats_parsed_fallback(metadata.as_ref());
                    let legacy_paths = if schema_has_add_stats_parsed(metadata.as_ref()) {
                        legacy_int96_stats_paths(metadata.as_ref())
                    } else {
                        Vec::new()
                    };
                    (needs_fallback, legacy_paths)
                } else {
                    (false, Vec::new())
                };
                Ok::<_, DataFusionError>((
                    object.location.clone(),
                    schema,
                    needs_fallback,
                    legacy_paths,
                ))
            }
        })
        .boxed() // Workaround https://github.com/rust-lang/rust/issues/64552
        // fetch schemas concurrently, if requested
        .buffer_unordered(
            state
                .config_options()
                .execution
                .meta_fetch_concurrency
                .get(),
        )
        .try_collect()
        .await?;

    let mut needs_stats_parsed_fallback = false;
    let mut legacy_paths = BTreeSet::new();
    let mut schemas = Vec::with_capacity(per_file.len());
    for (location, schema, file_needs_fallback, file_legacy_paths) in per_file {
        needs_stats_parsed_fallback |= file_needs_fallback;
        legacy_paths.extend(file_legacy_paths);
        schemas.push((location, schema));
    }

    // Schema inference adds fields based the order they are seen
    // which depends on the order the files are processed. For some
    // object stores (like local file systems) the order returned from list
    // is not deterministic. Thus, to ensure deterministic schema inference
    // sort the files first.
    // https://github.com/apache/datafusion/pull/6629
    schemas.sort_unstable_by(|(location1, _), (location2, _)| location1.cmp(location2));

    let mut seen = HashSet::new();
    for (location, schema) in &schemas {
        ensure_unique_field_names(schema, &mut seen).map_err(|err| {
            DataFusionError::Context(
                format!("Error when processing Parquet file {location}"),
                Box::new(err),
            )
        })?;
    }
    drop(seen);

    // Normalize dict-promoted schemas before merging so mixed dict/plain files merge cleanly.
    let mut schemas: Vec<Schema> = schemas.into_iter().map(|(_, schema)| schema).collect();
    if format.options().global.enable_rle_to_dictionary {
        schemas = crate::schema_coercion::uniform_dict_schemas(schemas);
    }

    let source_schemas = schemas.clone();
    let schema = if format.skip_metadata() {
        Schema::try_merge(clear_metadata(schemas))
    } else {
        Schema::try_merge(schemas)
    }?;

    let schema = mark_partially_present_fields_nullable(schema, &source_schemas);

    let schema = if format.binary_as_string() {
        transform_binary_to_string(&schema)
    } else {
        schema
    };

    let schema = if format.force_view_types() {
        transform_schema_to_view(&schema)
    } else {
        schema
    };

    Ok((
        Arc::new(schema),
        ParquetCheckpointStatsInfo {
            needs_stats_parsed_fallback,
            legacy_int96_stats_paths: legacy_paths.into_iter().collect(),
        },
    ))
}
// SPDX-SnippetEnd

#[derive(Default)]
struct ParquetCheckpointStatsInfo {
    needs_stats_parsed_fallback: bool,
    legacy_int96_stats_paths: Vec<Vec<String>>,
}

fn schema_has_add_stats_parsed(metadata: &ParquetMetaData) -> bool {
    let ParquetType::GroupType { fields, .. } =
        metadata.file_metadata().schema_descr().root_schema()
    else {
        return false;
    };
    fields.iter().any(|field| {
        field.name() == "add"
            && matches!(
                field.as_ref(),
                ParquetType::GroupType { fields, .. }
                    if fields
                        .iter()
                        .any(|child| child.name() == FIELD_NAME_STATS_PARSED)
            )
    })
}

/// Returns `true` if a Parquet checkpoint or sidecar file may contain an `add` row whose
/// `add.stats` JSON string is null while `add.stats_parsed` is present.
///
/// Conservatively returns `true` whenever `add.stats_parsed` is present in the file schema and
/// Parquet row-group null-count statistics cannot prove every `add` row has non-null `add.stats`.
fn parquet_file_needs_stats_parsed_fallback(metadata: &ParquetMetaData) -> bool {
    if !schema_has_add_stats_parsed(metadata) {
        return false;
    }
    let columns = metadata.file_metadata().schema_descr().columns();
    let path_idx = columns
        .iter()
        .position(|column| column.path().parts() == ["add", FIELD_NAME_PATH]);
    let stats_idx = columns
        .iter()
        .position(|column| column.path().parts() == ["add", FIELD_NAME_STATS]);
    let (Some(path_idx), Some(stats_idx)) = (path_idx, stats_idx) else {
        return true;
    };
    for row_group in metadata.row_groups() {
        if row_group.num_rows() <= 0 {
            continue;
        }
        let Some(stats_nulls) = row_group
            .columns()
            .get(stats_idx)
            .and_then(|column| column.statistics())
            .and_then(|stats| stats.null_count_opt())
        else {
            return true;
        };
        if stats_nulls == 0 {
            continue;
        }
        let Some(path_nulls) = row_group
            .columns()
            .get(path_idx)
            .and_then(|column| column.statistics())
            .and_then(|stats| stats.null_count_opt())
        else {
            return true;
        };
        if stats_nulls != path_nulls {
            return true;
        }
    }
    false
}

fn to_partitioned_files(metas: Vec<ObjectMeta>) -> Result<Vec<PartitionedFile>> {
    metas
        .into_iter()
        .map(|m| {
            let loc = m.location.as_ref();
            let filename = m.location.filename().unwrap_or(loc);
            let ver = parse_log_version_prefix(filename).ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "failed to parse delta log version from file '{filename}'"
                ))
            })?;
            let ver = i64::try_from(ver).map_err(|_| {
                DataFusionError::Plan(format!(
                    "delta log version '{ver}' does not fit into Int64 for file '{filename}'"
                ))
            })?;
            Ok(PartitionedFile {
                object_meta: m,
                partition_values: vec![ScalarValue::Int64(Some(ver))],
                range: None,
                statistics: None,
                ordering: None,
                extensions: Extensions::default(),
                metadata_size_hint: None,
                table_reference: None,
                arrow_schema: None,
            })
        })
        .collect()
}

/// Create partitioned files from V2 sidecar file metadata, assigning a fixed checkpoint version
/// as the partition value since sidecar filenames do not carry a version prefix.
fn to_partitioned_files_with_version(
    metas: Vec<ObjectMeta>,
    version: i64,
) -> Result<Vec<PartitionedFile>> {
    Ok(metas
        .into_iter()
        .map(|m| PartitionedFile {
            object_meta: m,
            partition_values: vec![ScalarValue::Int64(Some(version))],
            range: None,
            statistics: None,
            ordering: None,
            extensions: Extensions::default(),
            metadata_size_hint: None,
            table_reference: None,
            arrow_schema: None,
        })
        .collect())
}

fn to_file_groups(metas: Vec<ObjectMeta>, target_partitions: usize) -> Result<Vec<FileGroup>> {
    Ok(group_partitioned_files(
        to_partitioned_files(metas)?,
        target_partitions,
    ))
}

fn group_partitioned_files(
    mut files: Vec<PartitionedFile>,
    target_partitions: usize,
) -> Vec<FileGroup> {
    if files.is_empty() {
        return Vec::new();
    }

    // Metadata lookups are concurrent, so sort by path for stable EXPLAIN output.
    files.sort_by(|a, b| {
        a.object_meta
            .location
            .as_ref()
            .cmp(b.object_meta.location.as_ref())
    });
    let num_groups = std::cmp::min(target_partitions, files.len());
    let num_groups = num_groups.max(1);
    let chunk_size = files.len().div_ceil(num_groups);

    let mut groups = Vec::with_capacity(num_groups);
    while !files.is_empty() {
        let rest = if files.len() > chunk_size {
            files.split_off(chunk_size)
        } else {
            Vec::new()
        };
        groups.push(FileGroup::from(std::mem::take(&mut files)));
        files = rest;
    }
    groups
}

fn build_json_log_scan(
    object_store_url: ObjectStoreUrl,
    table_schema: TableSchema,
    metas: Vec<ObjectMeta>,
    target_partitions: usize,
    projection_indices: Option<Vec<usize>>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if metas.is_empty() {
        return Ok(None);
    }
    let source: Arc<dyn datafusion::datasource::physical_plan::FileSource> = Arc::new(
        datafusion::datasource::physical_plan::JsonSource::new(table_schema),
    );
    let groups = to_file_groups(metas, target_partitions)?;
    let config = FileScanConfigBuilder::new(object_store_url, source)
        .with_file_groups(groups)
        .with_projection_indices(projection_indices)?
        .build();
    Ok(Some(DataSourceExec::from_data_source(config)))
}

pub(super) struct DeltaLogDatasourceScans {
    pub checkpoint_scan: Option<Arc<dyn ExecutionPlan>>,
    pub commit_scan: Option<Arc<dyn ExecutionPlan>>,
    pub checkpoint_files: Vec<String>,
    pub commit_files: Vec<String>,
    pub needs_stats_parsed_fallback: bool,
    pub legacy_int96_stats_paths: Vec<Vec<String>>,
}

pub(super) async fn build_delta_log_datasource_scans_with_options(
    ctx: &PlannerContext<'_>,
    checkpoint_files: Vec<String>,
    commit_files: Vec<String>,
    sidecar_files: Vec<String>,
    options: LogScanOptions,
) -> Result<DeltaLogDatasourceScans> {
    let store = ctx.object_store()?;
    let log_store = ctx.log_store()?;
    let object_store_url = create_object_store_url(&log_store.config().location).map_err(|e| {
        DataFusionError::External(Box::<dyn std::error::Error + Send + Sync>::from(e))
    })?;

    // The checkpoint footers are cached under keys scoped to the object store and active vended
    // read route, both for schema inference and for the scan, so that the two share cache entries.
    // Workers rebuild the scan with a reader factory scoped the same way, in their own session.
    let metadata_cache = ctx
        .session()
        .runtime_env()
        .cache_manager
        .get_file_metadata_cache();

    // Commit/checkpoint lists are expected to be selected by the planner log-segment resolver.
    // This builder only materializes datasource scans from those resolved filenames.
    let table_root = Path::from_url_path(log_store.config().location.path())?;
    let table_root_path = &table_root;
    let (checkpoint_metas, commit_metas, sidecar_metas) = tokio::try_join!(
        head_many(&store, table_root_path, &checkpoint_files),
        head_many(&store, table_root_path, &commit_files),
        head_many(&store, table_root_path, &sidecar_files)
    )?;
    let (json_checkpoint_metas, parquet_checkpoint_metas): (Vec<_>, Vec<_>) =
        checkpoint_metas.into_iter().partition(|meta| {
            meta.location
                .filename()
                .is_some_and(is_json_checkpoint_filename)
        });

    // Resolve the checkpoint version for assigning to sidecar partition values.
    let checkpoint_version = checkpoint_files
        .first()
        .and_then(|f| parse_log_version_prefix(f))
        .map(|v| v as i64);

    // Infer schemas for parquet checkpoint files only. JSON commit files use the canonical
    // Delta log file schema (see `DELTA_LOG_FILE_SCHEMA`) to avoid type mismatches for
    // map-like fields (e.g. `add.partitionValues`).
    //
    // For V2 checkpoints with sidecars, infer the checkpoint schema from the Parquet sidecars
    // even when the top-level checkpoint manifest is JSON.
    let all_parquet_metas: Vec<ObjectMeta> = parquet_checkpoint_metas
        .iter()
        .chain(sidecar_metas.iter())
        .cloned()
        .collect();
    let metadata_size_hint = ctx
        .session()
        .config_options()
        .execution
        .parquet
        .metadata_size_hint;
    let (
        parquet_schema,
        ParquetCheckpointStatsInfo {
            needs_stats_parsed_fallback,
            legacy_int96_stats_paths,
        },
    ) = if all_parquet_metas.is_empty() {
        (None, ParquetCheckpointStatsInfo::default())
    } else {
        let (schema, stats_info) = infer_parquet_checkpoint_schema(
            ctx.session(),
            &store,
            &object_store_url,
            &metadata_cache,
            &all_parquet_metas,
            options.inspect_stats_parsed,
        )
        .await?;
        (Some(schema), stats_info)
    };
    let has_json_files = !json_checkpoint_metas.is_empty() || !commit_metas.is_empty();

    let replay_schema = match (parquet_schema, has_json_files) {
        (Some(p), _) => replay_scan_schema(&p)?,
        (None, true) => {
            // No parquet checkpoint exists (e.g. before the first checkpoint interval fires).
            // Use the canonical Delta log file schema so that `partitionValues` and other
            // map-like fields have the correct Map Arrow type instead of an inferred Struct.
            Arc::clone(&*DELTA_LOG_FILE_SCHEMA)
        }
        (None, false) => {
            return Err(DataFusionError::Plan(
                "no _delta_log files found to build log scan".to_string(),
            ));
        }
    };

    let projection_indices = if let Some(projection) = &options.projection {
        let mut projection = projection.clone();
        if !projection.iter().any(|col| col == COL_LOG_VERSION) {
            projection.push(COL_LOG_VERSION.to_string());
        }
        let file_schema_len = replay_schema.fields().len();
        let mut indices = Vec::with_capacity(projection.len());
        for col in &projection {
            if col == COL_LOG_VERSION {
                indices.push(file_schema_len);
                continue;
            }

            match replay_schema.index_of(col) {
                Ok(idx) => indices.push(idx),
                Err(_) => {
                    // Some Delta writers/checkpoint formats may omit an action column
                    // (for example, no `remove` records in a newly created table).
                    // Skip missing projected columns and let downstream replay logic
                    // treat them as absent.
                }
            }
        }
        Some(indices)
    } else {
        None
    };

    let target_partitions = ctx.session().config().target_partitions();
    let table_schema = TableSchema::builder(Arc::clone(&replay_schema))
        .with_table_partition_cols(vec![Arc::new(Field::new(
            COL_LOG_VERSION,
            DataType::Int64,
            false,
        ))])
        .build();

    let parquet_predicate = match options.parquet_predicate {
        Some(predicate) => Some(predicate),
        None => match options.checkpoint_pruning.as_ref() {
            Some(spec) if !all_parquet_metas.is_empty() => build_checkpoint_parquet_predicate(
                ctx.session(),
                spec,
                table_schema.table_schema().as_ref(),
                &legacy_int96_stats_paths,
                !commit_metas.is_empty(),
            )?,
            _ => None,
        },
    };

    let parquet_checkpoint_scan: Option<Arc<dyn ExecutionPlan>> = {
        // Keep the hint and INT96 coercion in the options so that they survive encoding for
        // workers. Spark writes checkpoint stats timestamps as INT96 by default; reading them as
        // microseconds (matching `checkpoint/mod.rs`) avoids nanosecond overflow outside ~1677-2262.
        let mut parquet_options = TableParquetOptions::default();
        parquet_options.global.metadata_size_hint = metadata_size_hint;
        parquet_options.global.coerce_int96 = Some(DFTimeUnit::Microsecond);
        if parquet_predicate.is_some() {
            parquet_options.global.pushdown_filters = true;
            parquet_options.global.reorder_filters = true;
        }
        let page_index_mode = PageIndexCacheMode::for_scan(
            parquet_options.global.enable_page_index,
            parquet_predicate.is_some(),
        );
        let mut source =
            with_parquet_options(ParquetSource::new(table_schema.clone()), parquet_options)
                .with_parquet_file_reader_factory(Arc::new(
                    ScopedParquetFileReaderFactory::new(
                        Arc::clone(&store),
                        &object_store_url,
                        ctx.session(),
                        metadata_cache,
                    )
                    .with_page_index_mode(page_index_mode),
                ));
        if let Some(predicate) = &parquet_predicate {
            source = source.with_predicate(Arc::clone(predicate));
        }
        let source: Arc<dyn datafusion::datasource::physical_plan::FileSource> = Arc::new(source);
        // Include V2 Parquet sidecars alongside any Parquet top-level checkpoint.
        let mut all_checkpoint_files = to_partitioned_files(parquet_checkpoint_metas)?;
        if let Some(cp_version) = checkpoint_version {
            let sidecar_partitioned = to_partitioned_files_with_version(sidecar_metas, cp_version)?;
            all_checkpoint_files.extend(sidecar_partitioned);
        }
        if all_checkpoint_files.is_empty() {
            None
        } else {
            let groups = group_partitioned_files(all_checkpoint_files, target_partitions);
            let conf = FileScanConfigBuilder::new(object_store_url.clone(), source)
                .with_file_groups(groups)
                .with_projection_indices(projection_indices.clone())?
                .build();
            Some(DataSourceExec::from_data_source(conf))
        }
    };

    let json_checkpoint_scan = build_json_log_scan(
        object_store_url.clone(),
        table_schema.clone(),
        json_checkpoint_metas,
        target_partitions,
        projection_indices.clone(),
    )?;

    let checkpoint_scan: Option<Arc<dyn ExecutionPlan>> =
        match (parquet_checkpoint_scan, json_checkpoint_scan) {
            (Some(parquet), Some(json)) => Some(UnionExec::try_new(vec![parquet, json])?),
            (Some(scan), None) | (None, Some(scan)) => Some(scan),
            (None, None) => None,
        };

    let commit_scan = build_json_log_scan(
        object_store_url,
        table_schema,
        commit_metas,
        target_partitions,
        projection_indices,
    )?;

    Ok(DeltaLogDatasourceScans {
        checkpoint_scan,
        commit_scan,
        checkpoint_files,
        commit_files,
        needs_stats_parsed_fallback,
        legacy_int96_stats_paths,
    })
}

#[expect(dead_code)]
pub async fn build_delta_log_datasource_union_with_options(
    ctx: &PlannerContext<'_>,
    checkpoint_files: Vec<String>,
    commit_files: Vec<String>,
    options: LogScanOptions,
) -> Result<(Arc<dyn ExecutionPlan>, Vec<String>, Vec<String>)> {
    let DeltaLogDatasourceScans {
        checkpoint_scan,
        commit_scan,
        checkpoint_files,
        commit_files,
        ..
    } = build_delta_log_datasource_scans_with_options(
        ctx,
        checkpoint_files,
        commit_files,
        vec![],
        options,
    )
    .await?;

    let mut inputs: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
    if let Some(cp) = checkpoint_scan {
        inputs.push(cp);
    }
    if let Some(c) = commit_scan {
        inputs.push(c);
    }

    Ok((UnionExec::try_new(inputs)?, checkpoint_files, commit_files))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::array::{ArrayRef, BinaryArray, Int64Array, RecordBatch};
    use datafusion::datasource::file_format::FileFormat;
    use datafusion::datasource::physical_plan::parquet::metadata::CachedParquetMetaData;
    use datafusion::execution::cache::cache_manager::{CacheManager, CacheManagerConfig};
    use datafusion::prelude::SessionContext;
    use object_store::PutPayload;
    use object_store::memory::InMemory;
    use parquet::arrow::ArrowWriter;

    use super::*;

    async fn put_parquet(
        store: &Arc<dyn ObjectStore>,
        path: &str,
        columns: Vec<(Field, ArrayRef)>,
    ) -> Result<ObjectMeta> {
        let (fields, arrays): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            HashMap::from([("k".to_string(), "v".to_string())]),
        ));
        let batch = RecordBatch::try_new(Arc::clone(&schema), arrays)?;
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, schema, None)?;
        writer.write(&batch)?;
        writer.close()?;
        let path = Path::from(path);
        store.put(&path, PutPayload::from(buf)).await?;
        Ok(store.head(&path).await?)
    }

    #[tokio::test]
    async fn checkpoint_schema_inference_reads_footers_through_scoped_cache() -> Result<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let field_metadata = HashMap::from([("f".to_string(), "m".to_string())]);
        let b = put_parquet(
            &store,
            "table/_delta_log/b.parquet",
            vec![
                (
                    Field::new("x", DataType::Int64, true).with_metadata(field_metadata.clone()),
                    Arc::new(Int64Array::from(vec![1])) as ArrayRef,
                ),
                (
                    Field::new("bin", DataType::Binary, true),
                    Arc::new(BinaryArray::from(vec![b"a".as_ref()])) as ArrayRef,
                ),
            ],
        )
        .await?;
        let a = put_parquet(
            &store,
            "table/_delta_log/a.parquet",
            vec![(
                Field::new("y", DataType::Int64, true).with_metadata(field_metadata),
                Arc::new(Int64Array::from(vec![2])) as ArrayRef,
            )],
        )
        .await?;
        let objects = vec![b, a];

        let ctx = SessionContext::new();
        let state = ctx.state();
        // DataFusion 56.0 gives the same schema here as the DataFusion commit credited above, since
        // the files have no extension type metadata and every field is nullable.
        let expected = ParquetFormat::default()
            .infer_schema(&state, &store, &objects)
            .await?;

        let shared =
            CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
        let url = ObjectStoreUrl::parse("memory://")?;
        let (actual, _) =
            infer_parquet_checkpoint_schema(&state, &store, &url, &shared, &objects, false).await?;

        assert_eq!(actual, expected);
        for object in &objects {
            let scoped_key = sail_cache::scope::try_scoped_path(&url, &state, &object.location)
                .ok_or_else(|| DataFusionError::Internal("expected scoped path".to_string()))?;
            let entry = shared.get(&scoped_key).ok_or_else(|| {
                DataFusionError::Internal("missing checkpoint footer".to_string())
            })?;
            let parquet = entry
                .file_metadata
                .as_any()
                .downcast_ref::<CachedParquetMetaData>()
                .ok_or_else(|| {
                    DataFusionError::Internal("expected Parquet metadata".to_string())
                })?;
            assert!(parquet.parquet_metadata().page_index().is_none());
            assert!(!shared.contains_key(&object.location));
        }
        Ok(())
    }

    #[test]
    #[expect(clippy::expect_used)]
    fn replay_schema_relaxes_checkpoint_fields_and_restores_log_fields() -> Result<()> {
        let parsed = Field::new(
            "partitionValues_parsed",
            DataType::Struct(Fields::from(vec![Arc::new(Field::new(
                "category",
                DataType::Utf8,
                false,
            ))])),
            false,
        );
        let checkpoint = Schema::new(vec![Field::new(
            "add",
            DataType::Struct(Fields::from(vec![
                Arc::new(Field::new("path", DataType::Utf8, false)),
                Arc::new(parsed),
            ])),
            true,
        )]);

        let replay = replay_scan_schema(&checkpoint).expect("replay schema should merge");
        let add = replay
            .field_with_name("add")
            .expect("add should be present");
        let DataType::Struct(add_fields) = add.data_type() else {
            return Err(DataFusionError::Plan(
                "add should remain a struct".to_string(),
            ));
        };
        let parsed = add_fields
            .find("partitionValues_parsed")
            .map(|(_, field)| field)
            .expect("parsed partition values should be present");
        let DataType::Struct(parsed_fields) = parsed.data_type() else {
            return Err(DataFusionError::Plan(
                "parsed partition values should remain a struct".to_string(),
            ));
        };

        assert!(parsed.is_nullable());
        assert!(parsed_fields[0].is_nullable());
        assert!(add_fields.find("deletionVector").is_some());
        assert!(replay.field_with_name("remove").is_ok());
        assert!(replay.field_with_name("domainMetadata").is_ok());
        assert!(replay.field_with_name("checkpointMetadata").is_ok());
        assert!(replay.field_with_name("sidecar").is_ok());
        Ok(())
    }
}
