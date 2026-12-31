// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/3607c314cbdd2ad06c6ee0677b92a29f695c71f3/crates/core/src/delta_datafusion/mod.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{
    DataType as ArrowDataType, Field, Schema as ArrowSchema, SchemaRef,
};
use datafusion::catalog::Session;
use datafusion::common::stats::{ColumnStatistics, Precision, Statistics};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::config::TableParquetOptions;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::ParquetFileReaderFactory;
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfig, FileScanConfigBuilder, ParquetSource, wrap_partition_type_in_dict,
    wrap_partition_value_in_dict,
};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::physical_expr::{LexOrdering, PhysicalExpr};
use object_store::path::Path;
use parquet::arrow::RowNumber;
use sail_cache::scope::{
    PageIndexCacheMode, ScopedParquetFileReaderFactory, ScopedParquetMetadataFetcher,
};
use sail_common_datafusion::min_max::min_max_agg::float_file_statistics_bounds;
use sail_common_datafusion::scan::{
    ParquetMetadataFetcher, load_parquet_scan_metadata_with_validation, with_parquet_options,
};
use sail_common_datafusion::schema_evolution::{
    FIELD_ALIASES_METADATA_KEY, SchemaEvolutionPhysicalExprAdapterFactoryWithMatching,
    StructFieldMatching,
};
use sail_common_datafusion::variant::with_variant_extension_if_marked_storage;
use sail_data_source::formats::parquet::ParquetPayloadSizes;

use crate::conversion::ScalarConverter;
use crate::datasource::deletion_vector::{DeltaFileDeletionVector, DeltaParquetSource};
use crate::datasource::file_metadata::{metadata_field, metadata_value};
use crate::datasource::pruning::{
    arrow_type_contains_timestamp, canonicalize_float_nan_scalar, has_widened_float_bounds,
    widen_timestamp_max_scalar,
};
use crate::datasource::{DeltaScanConfig, create_object_store_url, partitioned_file_from_action};
use crate::delta_log::LogStoreRef;
use crate::schema::arrow_field_physical_name;
use crate::spec::utils::decode_path;
use crate::spec::{Add, ColumnMappingMode};
use crate::table::DeltaSnapshot;

/// Parameters for building file scan configuration
pub struct FileScanParams<'a> {
    pub projection: Option<&'a Vec<usize>>,
    pub limit: Option<usize>,
    pub pushdown_filter: Option<Arc<dyn PhysicalExpr>>,
    pub sort_order: Option<LexOrdering>,
    /// How to populate table-level statistics for the scan.
    ///
    /// This is separate from per-file statistics attached to each [`PartitionedFile`].
    pub table_stats_mode: TableStatsMode,
}

/// Strategy for providing table-level statistics to DataFusion.
#[derive(Debug, Clone, Copy)]
pub enum TableStatsMode {
    /// Use snapshot/log-derived statistics for the provided `Add` actions.
    Snapshot,
    /// Aggregate statistics only from the provided `Add` actions (chunk-local).
    AddsOnly,
    /// Do not compute statistics; return unknown stats.
    Unknown,
}

impl TableStatsMode {
    fn needs_footer_ndv(self, num_files: usize, stats: &Statistics) -> bool {
        // Execution-time Add chunks cannot inform optimizer estimates.
        matches!(self, Self::Snapshot)
            && num_files == 1
            && stats
                .column_statistics
                .iter()
                .any(|col| matches!(col.distinct_count, Precision::Absent))
    }
}

pub(crate) fn physical_to_logical_name_map(snapshot: &DeltaSnapshot) -> HashMap<String, String> {
    let column_mapping_mode = snapshot.effective_column_mapping_mode();
    let mut physical_to_logical = HashMap::new();
    for field in snapshot.schema().fields() {
        let logical = field.name().clone();
        let physical = arrow_field_physical_name(field, column_mapping_mode).to_string();
        physical_to_logical.entry(physical).or_insert(logical);
    }
    physical_to_logical
}

pub(crate) fn file_scan_logical_names(
    snapshot: &DeltaSnapshot,
    scan_config: &DeltaScanConfig,
    file_schema: &SchemaRef,
) -> Vec<String> {
    let mut physical_to_logical = physical_to_logical_name_map(snapshot);
    if let Some(tracking) = &scan_config.row_tracking_columns {
        let properties = snapshot.table_properties();
        if let Some(id) = properties.materialized_row_id_column_name() {
            physical_to_logical.insert(id.to_owned(), tracking.row_id.clone());
        }
        if let Some(version) = properties.materialized_row_commit_version_column_name() {
            physical_to_logical.insert(version.to_owned(), tracking.commit_version.clone());
        }
    }
    let mut names = file_schema
        .fields()
        .iter()
        .map(|field| {
            physical_to_logical
                .get(field.name())
                .cloned()
                .unwrap_or_else(|| field.name().clone())
        })
        .collect::<Vec<_>>();
    names.extend(snapshot.metadata().partition_columns().iter().cloned());
    if !scan_config.file_constants().is_empty() {
        names.push(scan_config.file_constants_name().to_owned());
    }
    if let Some(file_column_name) = &scan_config.file_column_name {
        names.push(file_column_name.clone());
    }
    if let Some(commit_version_column_name) = &scan_config.commit_version_column_name {
        names.push(commit_version_column_name.clone());
    }
    if let Some(commit_timestamp_column_name) = &scan_config.commit_timestamp_column_name {
        names.push(commit_timestamp_column_name.clone());
    }
    if let Some(tracking) = &scan_config.row_tracking_columns {
        names.push(tracking.base_row_id.clone());
        names.push(tracking.default_commit_version.clone());
        names.push(tracking.row_index.clone());
    } else if let Some(row_index_column_name) = &scan_config.row_index_column_name {
        names.push(row_index_column_name.clone());
    }
    names
}

fn logical_file_schema_for_scan(
    physical_file_schema: &SchemaRef,
    logical_table_schema: &SchemaRef,
    column_mapping_mode: ColumnMappingMode,
) -> SchemaRef {
    let logical_fields_by_physical_name = logical_table_schema
        .fields()
        .iter()
        .map(|field| {
            (
                arrow_field_physical_name(field, column_mapping_mode).to_string(),
                Arc::clone(field),
            )
        })
        .collect::<HashMap<_, _>>();
    let fields = physical_file_schema
        .fields()
        .iter()
        .map(|physical_field| {
            logical_fields_by_physical_name
                .get(physical_field.name())
                .map(|logical_field| {
                    let field =
                        with_variant_extension_if_marked_storage(logical_field.as_ref().clone())
                            .with_name(physical_field.name());
                    let field = if column_mapping_mode == ColumnMappingMode::Id
                        && field.data_type().is_nested()
                    {
                        with_physical_name_aliases(field)
                    } else {
                        field
                    };
                    Arc::new(field)
                })
                .unwrap_or_else(|| Arc::clone(physical_field))
        })
        .collect::<Vec<_>>();

    Arc::new(ArrowSchema::new_with_metadata(
        fields,
        physical_file_schema.metadata().clone(),
    ))
}

/// Adds the physical name of a nested field and its children as schema evolution aliases in
/// column mapping ID mode.
///
/// Fields are matched by Parquet field ID in ID mode. The Parquet reader drops the field IDs
/// of nested fields when it coerces INT96 timestamps (as written by Spark by default), and
/// the alias lets such fields be matched by their physical name instead. Aliases only apply
/// to Parquet fields without a field ID. Top-level primitive fields keep their field IDs, so
/// they are left unchanged to avoid casts in the scan.
fn with_physical_name_aliases(field: Field) -> Field {
    let data_type = match field.data_type() {
        ArrowDataType::Struct(children) => ArrowDataType::Struct(
            children
                .iter()
                .map(|child| Arc::new(with_physical_name_aliases(child.as_ref().clone())))
                .collect::<Vec<_>>()
                .into(),
        ),
        ArrowDataType::List(child) => {
            ArrowDataType::List(Arc::new(with_physical_name_aliases(child.as_ref().clone())))
        }
        ArrowDataType::LargeList(child) => {
            ArrowDataType::LargeList(Arc::new(with_physical_name_aliases(child.as_ref().clone())))
        }
        ArrowDataType::FixedSizeList(child, size) => ArrowDataType::FixedSizeList(
            Arc::new(with_physical_name_aliases(child.as_ref().clone())),
            *size,
        ),
        ArrowDataType::Map(entries, sorted) => ArrowDataType::Map(
            Arc::new(with_physical_name_aliases(entries.as_ref().clone())),
            *sorted,
        ),
        other => other.clone(),
    };
    let mut metadata = field.metadata().clone();
    let physical_name = arrow_field_physical_name(&field, ColumnMappingMode::Id).to_string();
    if !metadata.contains_key(FIELD_ALIASES_METADATA_KEY)
        && let Ok(aliases) = serde_json::to_string(&[physical_name])
    {
        metadata.insert(FIELD_ALIASES_METADATA_KEY.to_string(), aliases);
    }
    field.with_data_type(data_type).with_metadata(metadata)
}

pub(crate) fn file_scan_projection_for_schema(
    snapshot: &DeltaSnapshot,
    scan_config: &DeltaScanConfig,
    file_schema: &SchemaRef,
    output_schema: &SchemaRef,
) -> Result<Vec<usize>> {
    let scan_names = file_scan_logical_names(snapshot, scan_config, file_schema);
    output_schema
        .fields()
        .iter()
        .map(|field| {
            scan_names
                .iter()
                .position(|name| name == field.name())
                .ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "Column '{}' is not available in Delta file scan schema",
                        field.name()
                    ))
                })
        })
        .collect()
}

/// Build a FileScanConfig from pruned files and scan configuration
pub async fn build_file_scan_config(
    snapshot: &DeltaSnapshot,
    log_store: &LogStoreRef,
    files: &[Add],
    scan_config: &DeltaScanConfig,
    params: FileScanParams<'_>,
    session: &dyn Session,
    file_schema: SchemaRef,
) -> Result<FileScanConfig> {
    // Get the complete schema that includes partition columns
    let complete_schema = match scan_config.schema.clone() {
        Some(schema) => schema,
        None => Arc::new(snapshot.schema().clone()),
    };
    let mut config = scan_config.clone();
    // A materialized tracking column can have the same physical name as a
    // generated path or row index. The scan restores logical names by position.
    if let Some(tracking) = &mut config.row_tracking_columns {
        let unique = |name: &str| super::RowTrackingScanColumns::unique_column(snapshot, name, &[]);
        if let Some(path) = &mut config.file_column_name {
            *path = unique(path);
        }
        if config.row_index_column_name.is_some() {
            tracking.row_index = unique(&tracking.row_index);
        }
    }
    let partition_columns_mapped = snapshot.physical_partition_columns();
    let physical_to_logical = physical_to_logical_name_map(snapshot);
    let logical_file_schema = logical_file_schema_for_scan(
        &file_schema,
        &complete_schema,
        snapshot.effective_column_mapping_mode(),
    );

    // Build file groups by partition values
    let mut file_groups: HashMap<
        Vec<datafusion::common::scalar::ScalarValue>,
        Vec<PartitionedFile>,
    > = HashMap::new();

    // Collect per-file statistics while building `PartitionedFile`s so we can reuse them to
    // produce chunk-local table statistics without re-parsing JSON.
    let mut per_file_stats: Vec<Arc<Statistics>> = Vec::new();

    let object_store_url = create_object_store_url(&log_store.config().location)?;
    let cached_indices = snapshot.add_indices_for_slice(files);
    let cached_stats_parsed = cached_indices
        .as_ref()
        .and_then(|_| snapshot.files_batch().ok())
        .and_then(|batch| {
            batch
                .column_by_name(crate::spec::fields::FIELD_NAME_STATS_PARSED)
                .and_then(|c| {
                    c.as_any()
                        .downcast_ref::<datafusion::arrow::array::StructArray>()
                })
        });
    for (pos, action) in files.iter().enumerate() {
        let location = rewrite_data_file_location(&log_store.config().location, &action.path)?;
        let mut part = partitioned_file_from_action(
            action,
            location,
            &partition_columns_mapped,
            &complete_schema,
        )?;
        let action_stats = match (cached_stats_parsed, cached_indices.as_ref()) {
            (Some(stats_parsed), Some(indices)) => {
                stats_for_parsed_row(stats_parsed, indices[pos], &file_schema)
            }
            _ => stats_for_add(action, &file_schema)?,
        };
        if let Some(stats) = action_stats {
            per_file_stats.push(Arc::clone(&stats));
            part.statistics = Some(stats);
        }
        if let Some(descriptor) = &action.deletion_vector {
            let physical_rows = part
                .statistics
                .as_ref()
                .and_then(|stats| match stats.num_rows {
                    Precision::Exact(rows) => Some(rows),
                    _ => None,
                });
            part.extensions.insert(DeltaFileDeletionVector {
                descriptor: descriptor.clone(),
                physical_rows,
            });
        }

        if !config.file_constants().is_empty() {
            let metadata = metadata_value(config.file_constants(), &object_store_url, &part)?;
            part.partition_values.push(metadata);
        }
        // Add file column if configured
        if config.file_column_name.is_some() {
            let path = decode_path(&action.path)
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            let partition_value = if config.wrap_partition_values {
                wrap_partition_value_in_dict(datafusion::common::scalar::ScalarValue::Utf8(Some(
                    path,
                )))
            } else {
                datafusion::common::scalar::ScalarValue::Utf8(Some(path))
            };
            part.partition_values.push(partition_value);
        }
        if config.commit_version_column_name.is_some() {
            part.partition_values
                .push(datafusion::common::scalar::ScalarValue::Int64(
                    action.commit_version,
                ));
        }
        if config.commit_timestamp_column_name.is_some() {
            part.partition_values
                .push(datafusion::common::scalar::ScalarValue::Int64(
                    action.commit_timestamp,
                ));
        }
        if config.row_tracking_columns.is_some() {
            part.partition_values
                .push(datafusion::common::scalar::ScalarValue::Int64(
                    action.base_row_id,
                ));
            part.partition_values
                .push(datafusion::common::scalar::ScalarValue::Int64(
                    action.default_row_commit_version,
                ));
        }

        file_groups
            .entry(part.partition_values.clone())
            .or_default()
            .push(part);
    }

    // Build table partition columns schema
    let mut table_partition_cols_schema = Vec::with_capacity(partition_columns_mapped.len());
    for column in &partition_columns_mapped {
        let field = complete_schema
            .field_with_name(&column.logical_name)
            .map_err(|_| {
                DataFusionError::Plan(format!(
                    "Partition column {} not found in schema",
                    column.logical_name
                ))
            })?;
        let corrected = if config.wrap_partition_values {
            match field.data_type() {
                ArrowDataType::Utf8
                | ArrowDataType::LargeUtf8
                | ArrowDataType::Binary
                | ArrowDataType::LargeBinary => {
                    wrap_partition_type_in_dict(field.data_type().clone())
                }
                _ => field.data_type().clone(),
            }
        } else {
            field.data_type().clone()
        };
        table_partition_cols_schema.push(Arc::new(
            field
                .as_ref()
                .clone()
                .with_name(&column.physical_name)
                .with_data_type(corrected),
        ));
    }

    if !config.file_constants().is_empty() {
        table_partition_cols_schema.push(metadata_field(
            config.file_constants_name(),
            config.file_constants(),
        ));
    }
    // Add file column to partition schema if configured
    if let Some(file_column_name) = &config.file_column_name {
        let field_name_datatype = if config.wrap_partition_values {
            wrap_partition_type_in_dict(ArrowDataType::Utf8)
        } else {
            ArrowDataType::Utf8
        };
        table_partition_cols_schema.push(Arc::new(Field::new(
            file_column_name.clone(),
            field_name_datatype,
            true,
        )));
    }
    if let Some(commit_version_column_name) = &config.commit_version_column_name {
        table_partition_cols_schema.push(Arc::new(Field::new(
            commit_version_column_name.clone(),
            ArrowDataType::Int64,
            true,
        )));
    }
    if let Some(commit_timestamp_column_name) = &config.commit_timestamp_column_name {
        table_partition_cols_schema.push(Arc::new(Field::new(
            commit_timestamp_column_name.clone(),
            ArrowDataType::Int64,
            true,
        )));
    }
    if let Some(tracking) = &config.row_tracking_columns {
        table_partition_cols_schema.push(Arc::new(Field::new(
            &tracking.base_row_id,
            ArrowDataType::Int64,
            true,
        )));
        table_partition_cols_schema.push(Arc::new(Field::new(
            &tracking.default_commit_version,
            ArrowDataType::Int64,
            true,
        )));
    }

    // Configure Parquet source with pushdown filter.
    let parquet_options = TableParquetOptions {
        global: session.config_options().execution.parquet.clone(),
        ..Default::default()
    };

    let has_deletion_vectors = files.iter().any(|add| add.deletion_vector.is_some());
    let mut table_schema = TableSchema::builder(logical_file_schema)
        .with_table_partition_cols(table_partition_cols_schema)
        .build();
    let mut row_index_name = config
        .row_tracking_columns
        .as_ref()
        .map(|tracking| tracking.row_index.clone())
        .or_else(|| config.row_index_column_name.clone());
    if row_index_name.is_none() && has_deletion_vectors {
        let mut name = "__sail_delta_physical_row_index".to_string();
        while table_schema.table_schema().field_with_name(&name).is_ok() {
            name.push('_');
        }
        row_index_name = Some(name);
    }
    let row_index = table_schema.table_schema().fields().len();
    if let Some(name) = &row_index_name {
        table_schema = TableSchema::builder(Arc::clone(table_schema.file_schema()))
            .with_table_partition_cols(table_schema.table_partition_cols().clone())
            .with_virtual_columns(vec![Arc::new(
                Field::new(name, ArrowDataType::Int64, false).with_extension_type(RowNumber),
            )])
            .build();
    }
    // Calculate table statistics.
    //
    // `Statistics::column_statistics` expects the same length as the table schema
    // (file schema + partition columns + optional virtual columns). If this vector is shorter,
    // projection statistics can panic when encountering a `Column` referring to a partition
    // column.
    let mut stats = match params.table_stats_mode {
        TableStatsMode::Snapshot => {
            let snapshot_schema = Arc::new(snapshot.schema().clone());
            let table_stats = match cached_indices.as_deref() {
                Some(indices) => snapshot.datafusion_table_statistics_for_indices(indices),
                None => snapshot.datafusion_table_statistics_for_adds(files),
            };
            table_stats
                .map(|stats| {
                    map_statistics_to_schema_with_name_mapping(
                        &stats,
                        &snapshot_schema,
                        table_schema.table_schema(),
                        Some(&physical_to_logical),
                    )
                })
                .unwrap_or_else(|| {
                    datafusion::common::stats::Statistics::new_unknown(
                        table_schema.table_schema().as_ref(),
                    )
                })
        }
        TableStatsMode::AddsOnly => {
            // Compute stats only for the current `files` slice to match chunked execution.
            // If any file is missing stats, fall back to unknown rather than mixing partial
            // aggregates (which can be misleading for the optimizer).
            let all_have_stats = per_file_stats.len() == files.len();
            if all_have_stats {
                aggregate_table_stats_from_files(&per_file_stats)
            } else {
                datafusion::common::stats::Statistics::new_unknown(
                    table_schema.table_schema().as_ref(),
                )
            }
        }
        TableStatsMode::Unknown => {
            datafusion::common::stats::Statistics::new_unknown(table_schema.table_schema().as_ref())
        }
    };
    let expected_cols = table_schema.table_schema().fields().len();
    if stats.column_statistics.len() < expected_cols {
        stats.column_statistics.extend(
            (0..(expected_cols - stats.column_statistics.len()))
                .map(|_| ColumnStatistics::new_unknown()),
        );
    } else if stats.column_statistics.len() > expected_cols {
        stats.column_statistics.truncate(expected_cols);
    }

    sanitize_statistics_for_schema(table_schema.table_schema(), &mut stats);
    // FileScanConfig needs the full column vector even for a narrow scan. DataFusion
    // cannot recalculate projected bytes for bit-packed booleans or fixed binary.
    if matches!(params.table_stats_mode, TableStatsMode::Snapshot)
        && let Some(indices) = params.projection
        && indices.len() < expected_cols
        && let Some(bytes) = projected_byte_size(&stats.column_statistics, indices.iter().copied())
    {
        stats.total_byte_size = Precision::Inexact(bytes);
    }

    let metadata_size_hint = parquet_options.global.metadata_size_hint;
    let store = session.runtime_env().object_store(&object_store_url)?;
    let metadata_cache = session
        .runtime_env()
        .cache_manager
        .get_file_metadata_cache();
    let metadata_fetcher =
        ScopedParquetMetadataFetcher::new(&object_store_url, session, Arc::clone(&metadata_cache))
            .with_immutable_files(true);
    let has_predicate = params.pushdown_filter.is_some() && config.enable_parquet_pushdown;
    let scoped_reader: Arc<dyn ParquetFileReaderFactory> = Arc::new(
        ScopedParquetFileReaderFactory::new(
            Arc::clone(&store),
            &object_store_url,
            session,
            metadata_cache,
        )
        .with_immutable_files(true)
        .with_page_index_mode(PageIndexCacheMode::for_scan(
            parquet_options.global.enable_page_index,
            has_predicate,
        )),
    );
    let reader_factory: Arc<dyn ParquetFileReaderFactory> =
        if sail_data_source::formats::parquet::schema_contains_float_or_variant(
            table_schema.file_schema(),
        ) {
            Arc::new(
                sail_data_source::formats::parquet::FloatSafeParquetReaderFactory(scoped_reader),
            )
        } else {
            scoped_reader
        };
    let mut parquet_source =
        with_parquet_options(ParquetSource::new(table_schema), parquet_options)
            .with_parquet_file_reader_factory(reader_factory);

    if let Some(predicate) = params.pushdown_filter
        && config.enable_parquet_pushdown
    {
        parquet_source = parquet_source.with_predicate(predicate);
    }

    let file_source: Arc<dyn datafusion::datasource::physical_plan::FileSource> =
        if has_deletion_vectors {
            Arc::new(DeltaParquetSource::new(
                parquet_source,
                row_index,
                log_store.config().location.clone(),
            ))
        } else {
            Arc::new(parquet_source)
        };

    // Build the final FileScanConfig
    let mut file_groups: Vec<FileGroup> = file_groups.into_values().map(FileGroup::from).collect();
    // If all files were filtered out, we still need to emit at least one partition
    // to pass datafusion sanity checks.
    // See https://github.com/apache/datafusion/issues/11322
    if file_groups.is_empty() {
        file_groups = vec![FileGroup::from(vec![])];
    }
    if let Some(sort_order) = &params.sort_order {
        let all_have_stats = file_groups
            .iter()
            .flat_map(FileGroup::iter)
            .all(|f| f.has_statistics());
        if all_have_stats {
            file_groups =
                FileScanConfig::split_groups_by_statistics(&file_schema, &file_groups, sort_order)?;
        }
    }

    let matching = match snapshot.effective_column_mapping_mode() {
        crate::spec::ColumnMappingMode::None => StructFieldMatching::Name,
        crate::spec::ColumnMappingMode::Name => StructFieldMatching::PhysicalName,
        crate::spec::ColumnMappingMode::Id => StructFieldMatching::FieldId,
    };
    file_groups = load_parquet_scan_metadata_with_validation(
        file_groups,
        &store,
        &metadata_fetcher,
        metadata_size_hint,
        session
            .config_options()
            .execution
            .meta_fetch_concurrency
            .into(),
        ParquetPayloadSizes::collector(
            file_source.table_schema().file_schema(),
            params.projection.map(Vec::as_slice),
            matching,
        ),
    )
    .await?;

    let single_file_meta = if params
        .table_stats_mode
        .needs_footer_ndv(files.len(), &stats)
    {
        file_groups
            .iter()
            .flat_map(FileGroup::iter)
            .next()
            .map(|f| (f.object_meta.clone(), f.metadata_size_hint))
    } else {
        None
    };
    if let Some((object_meta, size_hint)) = single_file_meta
        && let Ok(parquet_meta) = metadata_fetcher
            .fetch_metadata(&store, &object_meta, size_hint.or(metadata_size_hint), None)
            .await
        && parquet_meta.num_row_groups() == 1
    {
        let rg = parquet_meta.row_group(0);
        let schema_descr = parquet_meta.file_metadata().schema_descr();
        let file_fields = file_schema.fields();
        for (col_idx, col_chunk) in rg.columns().iter().enumerate() {
            let Some(dc) = col_chunk
                .statistics()
                .and_then(|s| s.distinct_count_opt())
                .and_then(|v| usize::try_from(v).ok())
            else {
                continue;
            };
            let col_descr = schema_descr.column(col_idx);
            let parts = col_descr.path().parts();
            if parts.len() != 1 {
                continue;
            }
            if let Some(field_idx) = file_fields.iter().position(|f| f.name() == &parts[0])
                && let Some(col_stats) = stats.column_statistics.get_mut(field_idx)
                && matches!(col_stats.distinct_count, Precision::Absent)
            {
                let clamped = match stats.num_rows.get_value() {
                    Some(&rows) => dc.min(rows),
                    None => dc,
                };
                col_stats.distinct_count = Precision::Inexact(clamped);
            }
        }
    }

    let file_scan_config = FileScanConfigBuilder::new(object_store_url, file_source)
        .with_file_groups(file_groups)
        .with_statistics(stats)
        .with_projection_indices(params.projection.cloned())?
        .with_limit(params.limit)
        .with_expr_adapter(Some(Arc::new(
            SchemaEvolutionPhysicalExprAdapterFactoryWithMatching::new_relaxed_timezone(matching),
        )))
        .build();

    Ok(file_scan_config)
}

fn aggregate_table_stats_from_files(file_stats: &[Arc<Statistics>]) -> Statistics {
    let mut num_rows = Precision::Exact(0usize);
    let mut column_statistics: Option<Vec<ColumnStatistics>> = None;

    for s in file_stats {
        num_rows = match (num_rows, s.num_rows) {
            (Precision::Exact(a), Precision::Exact(b)) => Precision::Exact(a.saturating_add(b)),
            _ => Precision::Absent,
        };

        match (&mut column_statistics, s.column_statistics.as_slice()) {
            (None, cols) => column_statistics = Some(cols.to_vec()),
            (Some(acc), cols) => {
                let n = acc.len().min(cols.len());
                for i in 0..n {
                    acc[i] = add_column_statistics(&acc[i], &cols[i]);
                }
            }
        }
    }

    Statistics {
        num_rows,
        total_byte_size: Precision::Absent,
        column_statistics: column_statistics.unwrap_or_default(),
    }
}

fn add_column_statistics(a: &ColumnStatistics, b: &ColumnStatistics) -> ColumnStatistics {
    ColumnStatistics {
        null_count: a.null_count.add(&b.null_count),
        max_value: merge_max_bounds(&a.max_value, &b.max_value),
        min_value: merge_min_bounds(&a.min_value, &b.min_value),
        sum_value: Precision::Absent,
        distinct_count: a.distinct_count.add(&b.distinct_count),
        byte_size: a.byte_size.add(&b.byte_size),
    }
}

pub(crate) fn sanitize_statistics_for_schema(schema: &SchemaRef, stats: &mut Statistics) {
    for (idx, field) in schema.fields().iter().enumerate() {
        if let Some(column_stats) = stats.column_statistics.get_mut(idx) {
            sanitize_column_statistics_for_field(column_stats, field.name(), field.data_type());
        }
    }
}

fn sanitize_column_statistics_for_field(
    column_stats: &mut ColumnStatistics,
    _column_name: &str,
    data_type: &ArrowDataType,
) {
    column_stats.min_value = sanitize_bound_for_type(&column_stats.min_value, data_type);
    column_stats.max_value = sanitize_bound_for_type(&column_stats.max_value, data_type);

    let min_type = column_stats
        .min_value
        .get_value()
        .map(ScalarValue::data_type);
    let max_type = column_stats
        .max_value
        .get_value()
        .map(ScalarValue::data_type);
    if let (Some(min_type), Some(max_type)) = (min_type, max_type)
        && min_type != max_type
    {
        column_stats.min_value = Precision::Absent;
        column_stats.max_value = Precision::Absent;
        return;
    }
    if let (Some(min), Some(max)) = (
        column_stats.min_value.get_value(),
        column_stats.max_value.get_value(),
    ) && matches!(min.partial_cmp(max), Some(Ordering::Greater))
    {
        column_stats.min_value = Precision::Absent;
        column_stats.max_value = Precision::Absent;
    }
}

pub(crate) fn map_statistics_to_schema(
    statistics: &Statistics,
    source_schema: &SchemaRef,
    target_schema: &SchemaRef,
) -> Statistics {
    map_statistics_to_schema_with_name_mapping(statistics, source_schema, target_schema, None)
}

pub(crate) fn projected_byte_size(
    columns: &[ColumnStatistics],
    mut indices: impl Iterator<Item = usize>,
) -> Option<usize> {
    indices.try_fold(0usize, |total, i| {
        total.checked_add(*columns.get(i)?.byte_size.get_value()?)
    })
}

pub(crate) fn map_statistics_to_schema_with_name_mapping(
    statistics: &Statistics,
    source_schema: &SchemaRef,
    target_schema: &SchemaRef,
    target_to_source_names: Option<&HashMap<String, String>>,
) -> Statistics {
    let column_statistics: Vec<_> = target_schema
        .fields()
        .iter()
        .map(|field| {
            let source_index = target_to_source_names
                .and_then(|names| names.get(field.name()))
                .and_then(|name| source_schema.index_of(name).ok())
                .or_else(|| source_schema.index_of(field.name()).ok());
            let mut column_statistics = source_index
                .and_then(|idx| statistics.column_statistics.get(idx).cloned())
                .unwrap_or_else(ColumnStatistics::new_unknown);
            sanitize_column_statistics_for_field(
                &mut column_statistics,
                field.name(),
                field.data_type(),
            );
            let bytes = statistics
                .num_rows
                .get_value()
                .and_then(|rows| match field.data_type() {
                    ArrowDataType::Boolean => Some(rows.div_ceil(8)),
                    ArrowDataType::FixedSizeBinary(width) => {
                        rows.checked_mul(usize::try_from(*width).ok()?)
                    }
                    ty => rows.checked_mul(ty.primitive_width()?),
                });
            if let Some(bytes) = bytes {
                column_statistics.byte_size = Precision::Inexact(bytes);
            }
            column_statistics
        })
        .collect();

    // A full-schema remap (including physical names) retains the live file estimate.
    // Empty projections need no value buffers even when row counts are missing.
    let total_byte_size = if target_schema.fields().is_empty()
        || target_schema.fields().len() < source_schema.fields().len()
    {
        projected_byte_size(&column_statistics, 0..column_statistics.len())
            .map(Precision::Inexact)
            .unwrap_or(statistics.total_byte_size)
    } else {
        statistics.total_byte_size
    };
    Statistics {
        num_rows: statistics.num_rows,
        total_byte_size,
        column_statistics,
    }
}

fn sanitize_bound_for_type(
    bound: &Precision<ScalarValue>,
    data_type: &ArrowDataType,
) -> Precision<ScalarValue> {
    let sanitized = bound.cast_to(data_type).unwrap_or(Precision::Absent);
    if sanitized.get_value().is_some_and(ScalarValue::is_null) {
        Precision::Absent
    } else {
        sanitized
    }
}

fn merge_max_bounds(
    a: &Precision<ScalarValue>,
    b: &Precision<ScalarValue>,
) -> Precision<ScalarValue> {
    if bounds_have_mismatched_types(a, b) {
        Precision::Absent
    } else {
        a.max(b)
    }
}

fn merge_min_bounds(
    a: &Precision<ScalarValue>,
    b: &Precision<ScalarValue>,
) -> Precision<ScalarValue> {
    if bounds_have_mismatched_types(a, b) {
        Precision::Absent
    } else {
        a.min(b)
    }
}

fn bounds_have_mismatched_types(a: &Precision<ScalarValue>, b: &Precision<ScalarValue>) -> bool {
    let lhs = match a {
        Precision::Exact(v) | Precision::Inexact(v) => Some(v),
        Precision::Absent => None,
    };
    let rhs = match b {
        Precision::Exact(v) | Precision::Inexact(v) => Some(v),
        Precision::Absent => None,
    };

    match (lhs, rhs) {
        (Some(lhs), Some(rhs)) => lhs.data_type() != rhs.data_type(),
        _ => false,
    }
}

pub(crate) fn rewrite_data_file_location(table_root: &url::Url, location: &str) -> Result<Path> {
    let mut root = table_root.clone();
    if !root.path().ends_with('/') {
        root.set_path(&format!("{}/", root.path()));
    }
    let url = crate::clone::data_file_url(&root, location)?;
    Ok(Path::from_url_path(url.path())?)
}

fn arrow_type_has_inexact_delta_bounds(data_type: &ArrowDataType) -> bool {
    match data_type {
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View => true,
        ArrowDataType::Dictionary(_, value) => arrow_type_has_inexact_delta_bounds(value),
        ArrowDataType::RunEndEncoded(_, values) => {
            arrow_type_has_inexact_delta_bounds(values.data_type())
        }
        dt => dt.is_nested(),
    }
}

fn stats_for_parsed_row(
    stats_parsed: &datafusion::arrow::array::StructArray,
    row: usize,
    file_schema: &SchemaRef,
) -> Option<Arc<Statistics>> {
    use datafusion::arrow::array::{Array, BooleanArray, Int64Array, StructArray};

    use crate::spec::fields::{
        STATS_FIELD_MAX_VALUES, STATS_FIELD_MIN_VALUES, STATS_FIELD_NULL_COUNT,
        STATS_FIELD_NUM_RECORDS, STATS_FIELD_TIGHT_BOUNDS,
    };

    if row >= stats_parsed.len() || stats_parsed.is_null(row) {
        return None;
    }
    let num_records_arr = stats_parsed
        .column_by_name(STATS_FIELD_NUM_RECORDS)
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())?;
    if row >= num_records_arr.len() || num_records_arr.is_null(row) {
        return None;
    }
    let num_records_i64 = num_records_arr.value(row);
    let tight_bounds = stats_parsed
        .column_by_name(STATS_FIELD_TIGHT_BOUNDS)
        .and_then(|c| c.as_any().downcast_ref::<BooleanArray>())
        .filter(|arr| row < arr.len() && !arr.is_null(row))
        .is_none_or(|arr| arr.value(row));

    let min_values = stats_parsed
        .column_by_name(STATS_FIELD_MIN_VALUES)
        .and_then(|c| c.as_any().downcast_ref::<StructArray>());
    let max_values = stats_parsed
        .column_by_name(STATS_FIELD_MAX_VALUES)
        .and_then(|c| c.as_any().downcast_ref::<StructArray>());
    let null_counts = stats_parsed
        .column_by_name(STATS_FIELD_NULL_COUNT)
        .and_then(|c| c.as_any().downcast_ref::<StructArray>());

    let mut column_statistics = Vec::with_capacity(file_schema.fields().len());
    for field in file_schema.fields() {
        let field_name = field.name();
        let exact_bounds = tight_bounds && !arrow_type_has_inexact_delta_bounds(field.data_type());
        let bound = |value| {
            if exact_bounds {
                Precision::Exact(value)
            } else {
                Precision::Inexact(value)
            }
        };
        let extract_bound = |struct_opt: Option<&StructArray>| -> Precision<ScalarValue> {
            let Some(struct_arr) = struct_opt else {
                return Precision::Absent;
            };
            if struct_arr.is_null(row) {
                return Precision::Absent;
            }
            let Some(col) = struct_arr.column_by_name(field_name) else {
                return Precision::Absent;
            };
            if col.is_null(row) {
                return Precision::Absent;
            }
            let Ok(mut val) = ScalarValue::try_from_array(col.as_ref(), row) else {
                return Precision::Absent;
            };
            if val.is_null() {
                return Precision::Absent;
            }
            if val.data_type() != *field.data_type() {
                match val.cast_to(field.data_type()) {
                    Ok(casted) if !casted.is_null() => val = casted,
                    _ => return Precision::Absent,
                }
            }
            bound(canonicalize_float_nan_scalar(val))
        };

        let mut min_value = extract_bound(min_values);
        let mut max_value = extract_bound(max_values);
        let null_count = null_counts
            .filter(|s| !s.is_null(row))
            .and_then(|s| s.column_by_name(field_name))
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .filter(|arr| row < arr.len() && !arr.is_null(row))
            .map(|arr| arr.value(row))
            .and_then(|value| {
                if value < 0 {
                    return None;
                }
                if tight_bounds {
                    Some(Precision::Exact(value as usize))
                } else if value == 0 || value == num_records_i64 {
                    Some(Precision::Inexact(value as usize))
                } else {
                    None
                }
            })
            .unwrap_or(Precision::Absent);

        if field.data_type().is_floating() {
            let non_null_count = match &null_count {
                Precision::Exact(null_count) if num_records_i64 >= 0 => {
                    (num_records_i64 as usize).checked_sub(*null_count)
                }
                _ => None,
            };
            (min_value, max_value) =
                float_file_statistics_bounds(min_value, max_value, non_null_count);
        }
        if arrow_type_contains_timestamp(field.data_type()) {
            min_value = min_value.to_inexact();
            max_value = max_value.map(widen_timestamp_max_scalar).to_inexact();
        }

        column_statistics.push(ColumnStatistics {
            null_count,
            max_value,
            min_value,
            sum_value: Precision::Absent,
            distinct_count: Precision::Absent,
            byte_size: Precision::Absent,
        });
    }

    let num_rows = if num_records_i64 >= 0 {
        Precision::Exact(num_records_i64 as usize)
    } else {
        Precision::Absent
    };

    Some(Arc::new(Statistics {
        num_rows,
        total_byte_size: Precision::Absent,
        column_statistics,
    }))
}

fn stats_for_add(action: &Add, file_schema: &SchemaRef) -> Result<Option<Arc<Statistics>>> {
    let stats = action
        .get_stats()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let Some(stats) = stats else {
        return Ok(None);
    };

    let mut column_statistics = Vec::with_capacity(file_schema.fields().len());
    for field in file_schema.fields() {
        let field_name = field.name();
        // Even with tight bounds, Delta string bounds may be truncated/padded and nested
        // bounds combine independent per-leaf extrema rather than exact composite values.
        let exact_bounds =
            stats.tight_bounds && !arrow_type_has_inexact_delta_bounds(field.data_type());
        let bound = |value| {
            if exact_bounds {
                Precision::Exact(value)
            } else {
                Precision::Inexact(value)
            }
        };
        let mut min_value = stats
            .min_values
            .get(field_name)
            .and_then(|value| {
                ScalarConverter::column_value_stat_to_arrow_scalar_value(value, field.data_type())
                    .ok()
                    .flatten()
            })
            .filter(|value| !value.is_null())
            .map(canonicalize_float_nan_scalar)
            .map(bound)
            .unwrap_or(Precision::Absent);
        let mut max_value = stats
            .max_values
            .get(field_name)
            .and_then(|value| {
                ScalarConverter::column_value_stat_to_arrow_scalar_value(value, field.data_type())
                    .ok()
                    .flatten()
            })
            .filter(|value| !value.is_null())
            .map(canonicalize_float_nan_scalar)
            .map(bound)
            .unwrap_or(Precision::Absent);
        if has_widened_float_bounds(field) {
            min_value = Precision::Absent;
            max_value = Precision::Absent;
        }
        let null_count = stats
            .null_count_value(field_name)
            .map(|value| {
                if stats.tight_bounds {
                    Precision::Exact(value.max(0) as usize)
                } else {
                    Precision::Inexact(value.max(0) as usize)
                }
            })
            .unwrap_or(Precision::Absent);

        // TODO: Pruning still uses the float maximum, which leaves out NaN.
        if field.data_type().is_floating() {
            let non_null_count = match &null_count {
                Precision::Exact(null_count) if stats.num_records >= 0 => {
                    (stats.num_records as usize).checked_sub(*null_count)
                }
                _ => None,
            };
            (min_value, max_value) =
                float_file_statistics_bounds(min_value, max_value, non_null_count);
        }
        if arrow_type_contains_timestamp(field.data_type()) {
            min_value = min_value.to_inexact();
            max_value = max_value.map(widen_timestamp_max_scalar).to_inexact();
        }

        column_statistics.push(ColumnStatistics {
            null_count,
            max_value,
            min_value,
            sum_value: Precision::Absent,
            distinct_count: Precision::Absent,
            byte_size: Precision::Absent,
        });
    }

    let num_rows = if stats.num_records >= 0 {
        Precision::Exact(stats.num_records as usize)
    } else {
        Precision::Absent
    };

    Ok(Some(Arc::new(Statistics {
        num_rows,
        total_byte_size: Precision::Absent,
        column_statistics,
    })))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use datafusion::arrow::array::{ArrayRef, Int32Array, StringArray, StructArray};
    use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema};
    use datafusion::common::ScalarValue;
    use datafusion::common::stats::{ColumnStatistics, Precision, Statistics};
    use object_store::path::Path;

    use super::{
        FIELD_ALIASES_METADATA_KEY, TableStatsMode, add_column_statistics,
        map_statistics_to_schema, map_statistics_to_schema_with_name_mapping,
        rewrite_data_file_location, sanitize_statistics_for_schema, stats_for_add,
        with_physical_name_aliases,
    };
    use crate::conversion::ScalarConverter;
    use crate::spec::Add;

    #[test]
    fn only_single_file_planning_needs_footer_ndv() {
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
        let mut stats = Statistics::new_unknown(&schema);
        assert!(TableStatsMode::Snapshot.needs_footer_ndv(1, &stats));
        assert!(!TableStatsMode::AddsOnly.needs_footer_ndv(1, &stats));
        assert!(!TableStatsMode::Unknown.needs_footer_ndv(1, &stats));
        assert!(!TableStatsMode::Snapshot.needs_footer_ndv(2, &stats));
        stats.column_statistics[0].distinct_count = Precision::Inexact(10);
        assert!(!TableStatsMode::Snapshot.needs_footer_ndv(1, &stats));
    }

    #[test]
    fn test_scalar_from_json_null_returns_typed_null() {
        #[expect(clippy::unwrap_used)]
        let value =
            ScalarConverter::json_to_arrow_scalar_value(&serde_json::Value::Null, &DataType::Int64)
                .unwrap();
        assert_eq!(value, Some(ScalarValue::Int64(None)));
    }

    #[test]
    fn test_add_column_statistics_absents_mismatched_bounds() {
        let lhs = ColumnStatistics {
            null_count: Precision::Absent,
            max_value: Precision::Exact(ScalarValue::Null),
            min_value: Precision::Exact(ScalarValue::Null),
            sum_value: Precision::Absent,
            distinct_count: Precision::Absent,
            byte_size: Precision::Absent,
        };
        let rhs = ColumnStatistics {
            null_count: Precision::Absent,
            max_value: Precision::Exact(ScalarValue::Int64(Some(5))),
            min_value: Precision::Exact(ScalarValue::Int64(Some(1))),
            sum_value: Precision::Absent,
            distinct_count: Precision::Absent,
            byte_size: Precision::Absent,
        };

        let merged = add_column_statistics(&lhs, &rhs);
        assert_eq!(merged.max_value, Precision::Absent);
        assert_eq!(merged.min_value, Precision::Absent);
    }

    #[test]
    fn test_sanitize_statistics_for_schema_removes_untyped_null_bounds() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
        let mut stats = Statistics {
            num_rows: Precision::Exact(10),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Absent,
                max_value: Precision::Exact(ScalarValue::Int64(Some(5))),
                min_value: Precision::Exact(ScalarValue::Null),
                sum_value: Precision::Absent,
                distinct_count: Precision::Absent,
                byte_size: Precision::Absent,
            }],
        };

        sanitize_statistics_for_schema(&schema, &mut stats);

        assert_eq!(
            stats.column_statistics[0].max_value,
            Precision::Exact(ScalarValue::Int64(Some(5)))
        );
        assert_eq!(stats.column_statistics[0].min_value, Precision::Absent);
    }

    #[test]
    fn test_sanitize_statistics_for_schema_removes_invalid_min_max() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, true)]));
        let mut stats = Statistics {
            num_rows: Precision::Exact(2),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Exact(0),
                max_value: Precision::Exact(ScalarValue::Int32(Some(22))),
                min_value: Precision::Exact(ScalarValue::Int32(Some(3))),
                sum_value: Precision::Absent,
                distinct_count: Precision::Absent,
                byte_size: Precision::Absent,
            }],
        };

        sanitize_statistics_for_schema(&schema, &mut stats);

        assert_eq!(stats.column_statistics[0].min_value, Precision::Absent);
        assert_eq!(stats.column_statistics[0].max_value, Precision::Absent);
    }

    #[test]
    fn projected_bytes_require_known_widths_and_rows() {
        let source = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("flag", DataType::Boolean, true),
            Field::new("s", DataType::Utf8, true),
        ]));
        let fixed = Arc::new(Schema::new(vec![
            source.field(1).clone(),
            source.field(0).clone(),
        ]));
        let mixed = Arc::new(Schema::new(vec![
            source.field(0).clone(),
            source.field(2).clone(),
        ]));
        let mut stats =
            Statistics::new_unknown(&source).with_total_byte_size(Precision::Inexact(4096));
        assert_eq!(
            map_statistics_to_schema(&stats, &source, &Arc::new(Schema::empty())).total_byte_size,
            Precision::Inexact(0)
        );
        for rows in [Precision::Absent, Precision::Inexact(usize::MAX)] {
            stats.num_rows = rows;
            assert_eq!(
                map_statistics_to_schema(&stats, &source, &fixed).total_byte_size,
                stats.total_byte_size
            );
        }
        stats.num_rows = Precision::Inexact(9);
        let projected = map_statistics_to_schema(&stats, &source, &fixed);
        assert_eq!(
            projected.column_statistics[0].byte_size,
            Precision::Inexact(2)
        );
        assert_eq!(
            projected.column_statistics[1].byte_size,
            Precision::Inexact(36)
        );
        assert_eq!(projected.total_byte_size, Precision::Inexact(38));
        assert_eq!(
            map_statistics_to_schema(&stats, &source, &mixed).total_byte_size,
            stats.total_byte_size
        );
    }

    #[test]
    fn test_map_statistics_to_schema_reorders_partition_columns_by_name() {
        let source_schema = Arc::new(Schema::new(vec![
            Field::new("load_date", DataType::Date32, true),
            Field::new("id", DataType::Utf8, true),
            Field::new("payload_column_1", DataType::Int32, true),
            Field::new("some_col", DataType::Utf8, true),
        ]));
        let target_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, true),
            Field::new("payload_column_1", DataType::Int32, true),
            Field::new("some_col", DataType::Utf8, true),
            Field::new("load_date", DataType::Date32, true),
        ]));
        let statistics = Statistics {
            num_rows: Precision::Exact(2),
            total_byte_size: Precision::Absent,
            column_statistics: vec![
                ColumnStatistics::new_unknown(),
                ColumnStatistics {
                    null_count: Precision::Exact(0),
                    max_value: Precision::Exact(ScalarValue::Utf8(Some("3".to_string()))),
                    min_value: Precision::Exact(ScalarValue::Utf8(Some("2".to_string()))),
                    sum_value: Precision::Absent,
                    distinct_count: Precision::Absent,
                    byte_size: Precision::Absent,
                },
                ColumnStatistics {
                    null_count: Precision::Exact(0),
                    max_value: Precision::Exact(ScalarValue::Int32(Some(22))),
                    min_value: Precision::Exact(ScalarValue::Int32(Some(3))),
                    sum_value: Precision::Absent,
                    distinct_count: Precision::Absent,
                    byte_size: Precision::Absent,
                },
                ColumnStatistics {
                    null_count: Precision::Exact(0),
                    max_value: Precision::Exact(ScalarValue::Utf8(Some("foo".to_string()))),
                    min_value: Precision::Exact(ScalarValue::Utf8(Some("foo".to_string()))),
                    sum_value: Precision::Absent,
                    distinct_count: Precision::Absent,
                    byte_size: Precision::Absent,
                },
            ],
        };

        let mapped = map_statistics_to_schema(&statistics, &source_schema, &target_schema);

        assert_eq!(mapped.num_rows, Precision::Exact(2));
        assert_eq!(mapped.column_statistics.len(), 4);
        assert_eq!(
            mapped.column_statistics[0].min_value,
            Precision::Exact(ScalarValue::Utf8(Some("2".to_string())))
        );
        assert_eq!(
            mapped.column_statistics[0].max_value,
            Precision::Exact(ScalarValue::Utf8(Some("3".to_string())))
        );
        assert_eq!(
            mapped.column_statistics[1].min_value,
            Precision::Exact(ScalarValue::Int32(Some(3)))
        );
        assert_eq!(
            mapped.column_statistics[1].max_value,
            Precision::Exact(ScalarValue::Int32(Some(22)))
        );
        assert_eq!(
            mapped.column_statistics[2].min_value,
            Precision::Exact(ScalarValue::Utf8(Some("foo".to_string())))
        );
        assert_eq!(mapped.column_statistics[3].byte_size, Precision::Inexact(8));
    }

    #[test]
    fn test_map_statistics_to_schema_supports_physical_column_names() {
        let source_schema = Arc::new(Schema::new(vec![Field::new(
            "payload_column_1",
            DataType::Int32,
            true,
        )]));
        let target_schema = Arc::new(Schema::new(vec![Field::new(
            "col-physical-payload",
            DataType::Int32,
            true,
        )]));
        let statistics = Statistics {
            num_rows: Precision::Exact(2),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Exact(0),
                max_value: Precision::Exact(ScalarValue::Int32(Some(22))),
                min_value: Precision::Exact(ScalarValue::Int32(Some(3))),
                sum_value: Precision::Absent,
                distinct_count: Precision::Absent,
                byte_size: Precision::Absent,
            }],
        };
        let physical_to_logical = HashMap::from([(
            "col-physical-payload".to_string(),
            "payload_column_1".to_string(),
        )]);

        let mapped = map_statistics_to_schema_with_name_mapping(
            &statistics,
            &source_schema,
            &target_schema,
            Some(&physical_to_logical),
        );

        assert_eq!(
            mapped.column_statistics[0].min_value,
            Precision::Exact(ScalarValue::Int32(Some(3)))
        );
        assert_eq!(
            mapped.column_statistics[0].max_value,
            Precision::Exact(ScalarValue::Int32(Some(22)))
        );
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn test_rewrite_data_file_locations() {
        let root = url::Url::parse("s3://bucket/table/").unwrap();
        for (input, expected) in [
            ("part=1/a.parquet", "table/part=1/a.parquet"),
            ("p=x:/part.parquet", "table/p=x:/part.parquet"),
            ("1x:/part.parquet", "table/1x:/part.parquet"),
            ("s3://bucket/source/a.parquet", "source/a.parquet"),
            (
                "part=space%20%23%20%2520/a.parquet",
                "table/part=space # %20/a.parquet",
            ),
            (
                "s3://bucket/source/space%20%23%20%2520/a.parquet",
                "source/space # %20/a.parquet",
            ),
        ] {
            assert_eq!(
                rewrite_data_file_location(&root, input).unwrap(),
                Path::parse(expected).unwrap()
            );
        }
        assert!(rewrite_data_file_location(&root, "s3://other-bucket/source/a.parquet").is_err());
        let root = url::Url::parse("file:///destination/").unwrap();
        assert_eq!(
            rewrite_data_file_location(&root, "file:///source/a.parquet").unwrap(),
            Path::from("source/a.parquet")
        );
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn string_prefix_bounds_are_inexact_even_without_deletions() {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let add = Add {
            stats: Some(
                r#"{"numRecords":1,"minValues":{"s":"ab"},"maxValues":{"s":"ab\u007f"},"nullCount":{"s":0}}"#
                    .to_string(),
            ),
            ..Default::default()
        };
        let stats = stats_for_add(&add, &schema).unwrap().unwrap();
        let column = &stats.column_statistics[0];
        assert_eq!(
            column.min_value,
            Precision::Inexact(ScalarValue::from("ab"))
        );
        assert_eq!(
            column.max_value,
            Precision::Inexact(ScalarValue::from("ab\x7f"))
        );
        assert_eq!(column.null_count, Precision::Exact(0));
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn nested_and_wrapped_string_bounds_are_inexact_even_without_deletions() {
        let inner_fields = Fields::from(vec![Field::new("s", DataType::Utf8, true)]);
        let outer_fields = Fields::from(vec![Field::new(
            "inner",
            DataType::Struct(inner_fields.clone()),
            true,
        )]);
        let pair_fields = Fields::from(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("nested", DataType::Struct(inner_fields.clone()), true),
            Field::new("outer", DataType::Struct(outer_fields.clone()), true),
            Field::new("pair", DataType::Struct(pair_fields.clone()), true),
            Field::new(
                "dict_s",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
            Field::new("id", DataType::Int32, true),
        ]));
        let add = Add {
            stats: Some(
                r#"{
                    "numRecords": 2,
                    "minValues": {
                        "nested": {"s": "ab"},
                        "outer": {"inner": {"s": "ab"}},
                        "pair": {"a": 1, "b": 50},
                        "dict_s": "ab",
                        "id": 1
                    },
                    "maxValues": {
                        "nested": {"s": "ab\u007f"},
                        "outer": {"inner": {"s": "ab\u007f"}},
                        "pair": {"a": 2, "b": 100},
                        "dict_s": "ab\u007f",
                        "id": 2
                    },
                    "nullCount": {
                        "nested": {"s": 0},
                        "outer": {"inner": {"s": 0}},
                        "pair": {"a": 0, "b": 0},
                        "dict_s": 0,
                        "id": 0
                    }
                }"#
                .to_string(),
            ),
            ..Default::default()
        };
        let stats = stats_for_add(&add, &schema).unwrap().unwrap();

        let make_nested_s = |val: &str| {
            ScalarValue::Struct(Arc::new(StructArray::new(
                inner_fields.clone(),
                vec![Arc::new(StringArray::from(vec![Some(val)])) as ArrayRef],
                None,
            )))
        };
        let make_outer_s = |val: &str| {
            let inner = Arc::new(StructArray::new(
                inner_fields.clone(),
                vec![Arc::new(StringArray::from(vec![Some(val)])) as ArrayRef],
                None,
            )) as ArrayRef;
            ScalarValue::Struct(Arc::new(StructArray::new(
                outer_fields.clone(),
                vec![inner],
                None,
            )))
        };
        let make_pair = |a: i32, b: i32| {
            ScalarValue::Struct(Arc::new(StructArray::new(
                pair_fields.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![Some(a)])) as ArrayRef,
                    Arc::new(Int32Array::from(vec![Some(b)])) as ArrayRef,
                ],
                None,
            )))
        };

        assert_eq!(
            stats.column_statistics[0].min_value,
            Precision::Inexact(make_nested_s("ab"))
        );
        assert_eq!(
            stats.column_statistics[0].max_value,
            Precision::Inexact(make_nested_s("ab\x7f"))
        );

        assert_eq!(
            stats.column_statistics[1].min_value,
            Precision::Inexact(make_outer_s("ab"))
        );
        assert_eq!(
            stats.column_statistics[1].max_value,
            Precision::Inexact(make_outer_s("ab\x7f"))
        );

        assert_eq!(
            stats.column_statistics[2].min_value,
            Precision::Inexact(make_pair(1, 50))
        );
        assert_eq!(
            stats.column_statistics[2].max_value,
            Precision::Inexact(make_pair(2, 100))
        );

        assert_eq!(
            stats.column_statistics[3].min_value,
            Precision::Inexact(ScalarValue::Dictionary(
                Box::new(DataType::Int32),
                Box::new(ScalarValue::Utf8(Some("ab".to_string()))),
            ))
        );
        assert_eq!(
            stats.column_statistics[3].max_value,
            Precision::Inexact(ScalarValue::Dictionary(
                Box::new(DataType::Int32),
                Box::new(ScalarValue::Utf8(Some("ab\x7f".to_string()))),
            ))
        );
        assert_eq!(stats.column_statistics[3].null_count, Precision::Exact(0));

        assert_eq!(
            stats.column_statistics[4].min_value,
            Precision::Exact(ScalarValue::Int32(Some(1)))
        );
        assert_eq!(
            stats.column_statistics[4].max_value,
            Precision::Exact(ScalarValue::Int32(Some(2)))
        );
        assert_eq!(stats.column_statistics[4].null_count, Precision::Exact(0));
    }

    #[test]
    #[expect(clippy::expect_used, clippy::unwrap_used)]
    fn test_stats_for_add_marks_wide_bounds_as_inexact() {
        let file_schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int32,
            true,
        )]));
        let add = Add {
            path: "part-000.parquet".to_string(),
            partition_values: HashMap::new(),
            size: 1,
            modification_time: 0,
            data_change: true,
            stats: Some(
                r#"{"numRecords":3,"tightBounds":false,"minValues":{"value":1},"maxValues":{"value":7},"nullCount":{"value":0}}"#
                    .to_string(),
            ),
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
            commit_version: None,
            commit_timestamp: None,
        };

        let stats = stats_for_add(&add, &file_schema)
            .unwrap()
            .expect("stats should be present");
        let column = &stats.column_statistics[0];

        assert_eq!(
            column.min_value,
            Precision::Inexact(ScalarValue::Int32(Some(1)))
        );
        assert_eq!(
            column.max_value,
            Precision::Inexact(ScalarValue::Int32(Some(7)))
        );
        assert_eq!(column.null_count, Precision::Inexact(0));
    }

    #[test]
    #[expect(clippy::expect_used, clippy::unwrap_used)]
    fn test_stats_for_add_does_not_fallback_to_a_colliding_logical_name() {
        let file_schema = Arc::new(Schema::new(vec![Field::new(
            "col-target",
            DataType::Int64,
            true,
        )]));
        let add = Add {
            path: "part-000.parquet".to_string(),
            partition_values: HashMap::new(),
            size: 1,
            modification_time: 0,
            data_change: true,
            stats: Some(
                r#"{"numRecords":1,"minValues":{"col-source":0},"maxValues":{"col-source":0},"nullCount":{"col-source":0}}"#
                    .to_string(),
            ),
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
            commit_version: None,
            commit_timestamp: None,
        };
        let stats = stats_for_add(&add, &file_schema)
            .unwrap()
            .expect("stats should be present");
        let column = &stats.column_statistics[0];

        assert_eq!(column.min_value, Precision::Absent);
        assert_eq!(column.max_value, Precision::Absent);
        assert_eq!(column.null_count, Precision::Absent);
    }

    #[test]
    fn physical_name_aliases_are_added_to_nested_fields() {
        let mapped = |name: &str, physical: &str, data_type: DataType| {
            Field::new(name, data_type, true).with_metadata(HashMap::from([(
                "delta.columnMapping.physicalName".to_string(),
                physical.to_string(),
            )]))
        };
        let child = mapped("a", "col-a", DataType::Int32);
        let field = mapped("s", "col-s", DataType::Struct(vec![child].into()));

        let field = with_physical_name_aliases(field);

        assert_eq!(
            field.metadata().get(FIELD_ALIASES_METADATA_KEY),
            Some(&r#"["col-s"]"#.to_string())
        );
        let child_aliases = match field.data_type() {
            DataType::Struct(children) => children[0].metadata().get(FIELD_ALIASES_METADATA_KEY),
            _ => None,
        };
        assert_eq!(child_aliases, Some(&r#"["col-a"]"#.to_string()));
    }
}
