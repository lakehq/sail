// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/eae7bf4fa1c037c0a065d1f36d0669f5bb97a9cf/datafusion/catalog-listing/src/table.rs

// The listing table planner is adapted from the DataFusion `ListingTable` implementation,
// specifically the `TableProvider::scan_with_args` trait method.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Metadata, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::datasource::physical_plan::{FileOutputMode, FileSinkConfig};
use datafusion::execution::cache::cache_manager::CachedFileMetadata;
use datafusion::execution::cache::{SchemaFingerprint, TableScopedPath};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::expr_rewriter::unnormalize_cols;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{
    Expr, LogicalPlan, ScalarUDF, TableScan, TableSource, UserDefinedLogicalNode,
};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{
    Partitioning, PhysicalExpr, ScalarFunctionExpr, create_lex_ordering,
};
use datafusion::physical_expr_common::sort_expr::LexOrdering;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use datafusion_common::stats::Precision;
use datafusion_common::{DFSchema, Result, Statistics, internal_err, plan_err};
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::{
    FileScanConfig, output_range_partitioning_from_split_points,
};
use datafusion_datasource::source::DataSourceExec;
use datafusion_datasource::{ListingTableUrl, PartitionedFile};
use futures::{Stream, StreamExt, TryStreamExt, future, stream};
use log::debug;
use object_store::ObjectStore;
use sail_cache::scope::{
    can_cache_after_policy_check, object_meta_matches_cached, read_route_cache_policy_with_version,
    should_bypass_unvalidated_remote_cache, try_scoped_path_with_policy,
};
use sail_common_datafusion::datasource::create_sort_order;
use sail_common_datafusion::rename::physical_plan::rename_physical_plan;
use sail_common_datafusion::scan::ParquetScanMetadata;
use sail_common_datafusion::schema_evolution::StructFieldMatching;
use sail_common_datafusion::streaming::event::schema::is_flow_event_schema;
use sail_physical_plan::barrier::BarrierExec;
use uuid::Uuid;

use crate::listing::commit::FileWriteOverwriteMode;
use crate::listing::delete::FileDeleteExec;
use crate::listing::helpers::{
    GlobPartitionMatcher, filter_partitioned_file, pruned_partition_list_with_fields,
    validate_partition_directory,
};
use crate::listing::partition::qualified_partition_path;
use crate::listing::partition_write::{HivePartitionValue, HivePartitionWriteExec};
use crate::listing::registered::{RegisteredTableSource, prepare_registered_scan};
use crate::listing::source::{ListingScanInput, ListingSinkInput};
use crate::listing::staged_commit::{
    StagedFileWriteCommitExec, StagedFileWriteExec, staging_directory_path,
};
use crate::listing::table::ListingTableSource;
use crate::listing::utils::{
    has_hidden_path_component, in_partition_directories, is_direct_input, is_metadata_file,
    list_all_files, list_partition_files, matches_path_glob_filter,
};
use crate::listing::write::{FileWriteNode, FileWriteOptions};

/// Result of a file listing operation for listing table scans.
#[derive(Debug)]
struct ListFilesResult {
    file_groups: Vec<FileGroup>,
    statistics: Statistics,
    partitioning: Option<Partitioning>,
}

/// Physical planner for logical listing table scans.
///
/// Plans `ListingTableSource` table scans directly without an intermediate `TableProvider`.
#[derive(Debug, Default)]
pub struct ListingPhysicalPlanner {
    // One candidate per root for this physical plan. Never keep a scan alive.
    scans: Mutex<HashMap<ListingTableUrl, Weak<DataSourceExec>>>,
}

impl ListingPhysicalPlanner {
    fn build_scan(
        &self,
        root: &ListingTableUrl,
        mut config: FileScanConfig,
    ) -> Arc<DataSourceExec> {
        let mut scans = self.scans.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = scans.entry(root.clone()).or_default();
        let Some(previous) = entry.upgrade() else {
            let plan = DataSourceExec::from_data_source(config);
            *entry = Arc::downgrade(&plan);
            return plan;
        };
        drop(scans);
        if let Some(scan) = previous.data_source().downcast_ref::<FileScanConfig>()
            && scan.file_source.table_schema().table_schema()
                == config.file_source.table_schema().table_schema()
        {
            share_file_metadata(&scan.file_groups, &mut config.file_groups);
        }
        DataSourceExec::from_data_source(config)
    }
}

// Both listings have already resolved their own read routes, validated footers
// and collected statistics. Share only equal immutable values. File order,
// pruning, ranges and execution state remain independent for each scan.
fn share_file_metadata(previous: &[FileGroup], current: &mut [FileGroup]) {
    // split_files sorts by path. Compare in lockstep without allocating a
    // per-file index. Different groupings or filtered lists may miss sharing.
    let mut files = previous.iter().flat_map(FileGroup::iter);
    for group in current {
        for (i, other) in (0..group.len()).zip(&mut files) {
            let file = &mut group[i];
            if file.object_meta != other.object_meta {
                continue;
            }
            if let (Some(stats), Some(candidate)) = (&mut file.statistics, &other.statistics)
                && !Arc::ptr_eq(stats, candidate)
                && stats.as_ref() == candidate.as_ref()
                && same_statistic_types(stats, candidate)
            {
                *stats = Arc::clone(candidate);
            }
            if let Some(metadata) = other.extensions.get_arc::<ParquetScanMetadata>()
                && file.extensions.get::<ParquetScanMetadata>() == Some(metadata.as_ref())
            {
                file.extensions.insert_arc(metadata);
            }
        }
    }
}

// ScalarValue equality ignores timestamp time zones. Keep the exact scalar
// types as well as values when replacing statistics.
fn same_statistic_types(left: &Statistics, right: &Statistics) -> bool {
    left.column_statistics
        .iter()
        .zip(&right.column_statistics)
        .all(|(a, b)| {
            [
                (&a.min_value, &b.min_value),
                (&a.max_value, &b.max_value),
                (&a.sum_value, &b.sum_value),
            ]
            .into_iter()
            .all(|(x, y)| {
                x.get_value().map(|v| v.data_type()) == y.get_value().map(|v| v.data_type())
            })
        })
}

#[async_trait]
impl ExtensionPlanner for ListingPhysicalPlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> datafusion_common::Result<Option<Arc<dyn ExecutionPlan>>> {
        if let Some(node) = node.as_any().downcast_ref::<FileWriteNode>() {
            let [logical_input] = logical_inputs else {
                return internal_err!("FileWriteNode requires exactly one logical input");
            };
            let [physical_input] = physical_inputs else {
                return internal_err!("FileWriteNode requires exactly one physical input");
            };
            return plan_file_write_options(
                session,
                logical_input.schema(),
                physical_input.clone(),
                node.options(),
            )
            .await
            .map(Some);
        }
        Ok(None)
    }

    async fn plan_table_scan(
        &self,
        _planner: &dyn PhysicalPlanner,
        scan: &TableScan,
        session: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> datafusion_common::Result<Option<Arc<dyn ExecutionPlan>>> {
        plan_listing_table_scan_inner(
            Some(self),
            session,
            &scan.source,
            scan.projection.as_deref(),
            &scan.filters,
            scan.fetch,
            Some(scan.projected_schema.inner()),
        )
        .await
    }
}

/// Plans a physical scan for a [`ListingTableSource`] or [`RegisteredTableSource`] directly,
/// without requiring a DataFusion `TableScan` logical node.
pub(crate) async fn plan_listing_table_scan(
    session: &dyn Session,
    table_source: &Arc<dyn TableSource>,
    projection: Option<&[usize]>,
    filters: &[Expr],
    limit: Option<usize>,
    projected_schema: Option<&SchemaRef>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    plan_listing_table_scan_inner(
        None,
        session,
        table_source,
        projection,
        filters,
        limit,
        projected_schema,
    )
    .await
}

async fn plan_listing_table_scan_inner(
    planner: Option<&ListingPhysicalPlanner>,
    session: &dyn Session,
    table_source: &Arc<dyn TableSource>,
    projection: Option<&[usize]>,
    filters: &[Expr],
    limit: Option<usize>,
    projected_schema: Option<&SchemaRef>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let filters = unnormalize_cols(filters.to_vec());
    let resolved;
    let source = if let Some(registered) = table_source.downcast_ref::<RegisteredTableSource>() {
        let Some(source) = registered.resolve(session, &filters).await? else {
            let schema = projected_schema.cloned().unwrap_or_else(|| {
                let full = table_source.schema();
                match projection {
                    Some(indices) => {
                        Arc::new(full.project(indices).unwrap_or_else(|_| (*full).clone()))
                    }
                    None => full,
                }
            });
            return Ok(Some(Arc::new(EmptyExec::new(schema))));
        };
        resolved = source;
        &resolved
    } else {
        table_source
    };
    let Some(source) = source.downcast_ref::<ListingTableSource>() else {
        return Ok(None);
    };

    let expected_schema = projected_schema.cloned().unwrap_or_else(|| {
        let full = source.schema();
        match projection {
            Some(indices) => Arc::new(full.project(indices).unwrap_or_else(|_| (*full).clone())),
            None => full,
        }
    });
    let projection = source.scan_projection(projection);

    let (partition_filters, filters) = source.split_partition_filters(filters);

    let statistic_file_limit = if filters.is_empty() { limit } else { None };

    let prepared = match source.registered_read {
        Some(options) => Some(prepare_registered_scan(source, session, options).await?),
        None => None,
    };
    let (source, remaining_filters) = match &prepared {
        Some(prepared) => (prepared, &[][..]),
        None => (source, partition_filters.as_slice()),
    };
    let ListFilesResult {
        mut file_groups,
        statistics,
        mut partitioning,
    } = list_files_for_scan(source, session, remaining_filters, statistic_file_limit).await?;

    let table_schema = source.config().schema.table_schema();
    if file_groups.is_empty() {
        return Ok(Some(Arc::new(EmptyExec::new(expected_schema))));
    }

    let output_ordering =
        try_create_output_ordering(source, session.execution_props(), &file_groups)?;

    match session
        .config_options()
        .execution
        .split_file_groups_by_statistics
        .then(|| {
            output_ordering.first().map(|output_ordering| {
                FileScanConfig::split_groups_by_statistics_with_target_partitions(
                    table_schema,
                    &file_groups,
                    output_ordering,
                    source.config().target_partitions,
                )
            })
        })
        .flatten()
    {
        Some(Err(e)) => debug!("failed to split file groups by statistics: {e}"),
        Some(Ok(new_groups)) => {
            if new_groups.len() <= source.config().target_partitions {
                file_groups = new_groups;
                partitioning = None;
            } else {
                debug!(
                    "attempted to split file groups by statistics, but there were more file groups than target_partitions; falling back to unordered"
                )
            }
        }
        None => {} // no ordering required
    };

    // If user specified ordering, that's already handled in `try_create_output_ordering`.
    // When no ordering is specified and we derived ordering from files, keep it.
    let Some((root, _)) = source.config().table_paths.first() else {
        return Ok(Some(Arc::new(EmptyExec::new(Arc::new(Schema::empty())))));
    };

    let config = source
        .config()
        .read_format
        .scan(
            session,
            ListingScanInput {
                object_store_url: root.url.object_store(),
                file_groups,
                constraints: source.config().constraints.clone(),
                projection,
                limit,
                preserve_order: false,
                output_ordering,
                statistics,
                output_partitioning: partitioning,
                schema: source.config().schema.clone(),
                compression: source.config().compression,
            },
        )
        .await?;

    let plan = match planner {
        Some(planner) => planner.build_scan(&root.url, config),
        None => DataSourceExec::from_data_source(config),
    };
    let names = expected_schema.fields();
    if prepared.is_some()
        && !plan
            .schema()
            .fields()
            .iter()
            .map(|f| f.name())
            .eq(names.iter().map(|f| f.name()))
    {
        let names = names
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        return Ok(Some(rename_physical_plan(plan, &names)?));
    }
    Ok(Some(plan))
}

pub(crate) async fn plan_file_write_options(
    session: &dyn Session,
    input_df_schema: &DFSchema,
    physical_input: Arc<dyn ExecutionPlan>,
    options: &FileWriteOptions,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    if is_flow_event_schema(input_df_schema.as_arrow()) {
        return plan_err!("cannot write streaming data to listing table");
    }
    let FileWriteOptions {
        format,
        url,
        overwrite,
        catalog_commit,
        partition_by,
        sort_by,
        partition_time_zone,
    } = options;
    let ansi = session
        .config()
        .get_extension::<sail_common_datafusion::session::config::SessionConfigService>()
        .map(|config| config.get_option("spark.sql.ansi.enabled"))
        .transpose()?
        .flatten();
    let ansi =
        crate::listing::partition::boolean_option("spark.sql.ansi.enabled", ansi.as_deref(), true)?;
    let table_path = ListingTableUrl::try_new(url.clone(), None)?;
    let object_store_url = table_path.object_store();
    let input_schema = physical_input.schema();
    // Partition column names are already resolved using the session case-sensitivity setting
    // during logical planning. Keep exact names in the declared partition_by order.
    let table_partition_cols = partition_by
        .iter()
        .map(|field| {
            if input_schema.index_of(&field.column).is_err() {
                return datafusion_common::plan_err!(
                    "partition column '{}' does not exist in schema {}",
                    field.column,
                    input_schema
                );
            }
            Ok((field.column.clone(), DataType::Null))
        })
        .collect::<datafusion_common::Result<Vec<_>>>()?;
    // The file sink of DataFusion takes the values of the partition columns
    // as the strings that it writes in the names of the partition directories.
    let writes_table_directory = format.writes_table_directory();
    let use_staged_commit = !writes_table_directory
        && (!partition_by.is_empty()
            || catalog_commit.is_some()
            || matches!(
                overwrite,
                FileWriteOverwriteMode::Static { .. } | FileWriteOverwriteMode::Dynamic
            ));
    // Partition columns reach the DataFusion file sink as strings, which keep no ordering, so only
    // an unpartitioned input hands its ordering on. Formats that write the table directory keep
    // the order themselves.
    let input_ordering = (table_partition_cols.is_empty() && !writes_table_directory)
        .then(|| physical_input.output_ordering().cloned())
        .flatten();
    let physical_input = if table_partition_cols.is_empty() || writes_table_directory {
        physical_input
    } else {
        let schema = physical_input.schema();
        let exprs = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), index));
                let column = if table_partition_cols
                    .iter()
                    .any(|(name, _)| name == field.name())
                {
                    let mut args = vec![column];
                    if let Some(zone) = partition_time_zone {
                        args.push(Arc::new(
                            datafusion::physical_expr::expressions::Literal::new(
                                datafusion_common::ScalarValue::from(zone.as_str()),
                            ),
                        ));
                    }
                    args.push(Arc::new(
                        datafusion::physical_expr::expressions::Literal::new(
                            datafusion_common::ScalarValue::Boolean(Some(ansi)),
                        ),
                    ));
                    Arc::new(ScalarFunctionExpr::try_new(
                        Arc::new(ScalarUDF::from(HivePartitionValue::default())),
                        args,
                        &schema,
                        Arc::clone(session.config().options()),
                    )?)
                } else {
                    column
                };
                Ok((column, field.name().clone()))
            })
            .collect::<datafusion_common::Result<Vec<_>>>()?;
        Arc::new(ProjectionExec::try_new(exprs, physical_input)?)
    };
    let write_id = Uuid::new_v4();
    let staging_dir = staging_directory_path(table_path.prefix(), &write_id);
    let (sink_url, sink_table_path) = if use_staged_commit {
        let mut staged_url = url.clone();
        let staging_name = staging_dir.filename().unwrap_or_default().to_string();
        {
            let mut segments = staged_url.path_segments_mut().map_err(|_| {
                datafusion_common::plan_datafusion_err!("invalid output URL: {url}")
            })?;
            segments.pop_if_empty();
            segments.push(&staging_name);
            segments.push("");
        }
        let staged_listing = ListingTableUrl::try_new(staged_url.clone(), None)?;
        (staged_url, staged_listing)
    } else {
        (url.clone(), table_path.clone())
    };
    let conf = FileSinkConfig {
        original_url: sink_url.to_string(),
        object_store_url: object_store_url.clone(),
        file_group: Default::default(),
        table_paths: vec![sink_table_path],
        output_schema: physical_input.schema(),
        table_partition_cols,
        insert_op: InsertOp::Append,
        keep_partition_by_columns: false,
        file_extension: String::new(),
        file_output_mode: FileOutputMode::Automatic,
    };
    // Without a bucket sort, the DataFusion file sink keeps the order of its input in each file.
    let sort_order = create_sort_order(session, sort_by.clone(), input_df_schema)?
        .or_else(|| input_ordering.map(Into::into));
    let plan = format
        .sink(
            session,
            ListingSinkInput {
                input: physical_input,
                sink: conf,
                partition_time_zone: partition_time_zone.clone(),
                partition_ansi_mode: ansi,
                sort_order,
                write_id,
                overwrite: overwrite.clone(),
                catalog_commit: catalog_commit.clone(),
            },
        )
        .await?;
    let plan: Arc<dyn ExecutionPlan> = if partition_by.is_empty() || writes_table_directory {
        plan
    } else {
        Arc::new(HivePartitionWriteExec::new(plan))
    };
    if use_staged_commit {
        let staged_writer = Arc::new(StagedFileWriteExec::new(
            plan,
            object_store_url.clone(),
            staging_dir,
        ));
        Ok(Arc::new(StagedFileWriteCommitExec::new(
            staged_writer,
            object_store_url,
            table_path.prefix().clone(),
            write_id,
            overwrite.clone(),
            catalog_commit.clone(),
        )))
    } else if matches!(overwrite, FileWriteOverwriteMode::Full) && !writes_table_directory {
        let delete = Arc::new(FileDeleteExec::new(
            object_store_url,
            table_path.prefix().clone(),
        ));
        Ok(Arc::new(BarrierExec::new(vec![delete], plan)))
    } else {
        Ok(plan)
    }
}

fn try_create_output_ordering(
    source: &ListingTableSource,
    execution_props: &datafusion::logical_expr::execution_props::ExecutionProps,
    file_groups: &[FileGroup],
) -> datafusion_common::Result<Vec<LexOrdering>> {
    if !source.config().file_sort_order.is_empty() {
        return create_lex_ordering(
            source.config().schema.table_schema(),
            &source.config().file_sort_order,
            execution_props,
        );
    }
    if let Some(ordering) = derive_common_ordering_from_files(file_groups) {
        return Ok(vec![ordering]);
    }
    Ok(vec![])
}

fn derive_common_ordering_from_files(file_groups: &[FileGroup]) -> Option<LexOrdering> {
    enum CurrentOrderingState {
        FirstFile,
        SomeOrdering(LexOrdering),
        NoOrdering,
    }
    let mut state = CurrentOrderingState::FirstFile;

    for group in file_groups {
        for file in group.iter() {
            state = match (&state, &file.ordering) {
                (CurrentOrderingState::FirstFile, Some(ordering)) => {
                    CurrentOrderingState::SomeOrdering(ordering.clone())
                }
                (CurrentOrderingState::FirstFile, None) => CurrentOrderingState::NoOrdering,
                (CurrentOrderingState::SomeOrdering(current), Some(ordering)) => {
                    let prefix_len = current
                        .as_ref()
                        .iter()
                        .zip(ordering.as_ref().iter())
                        .take_while(|(a, b)| a == b)
                        .count();
                    if prefix_len == 0 {
                        log::trace!(
                            "Cannot derive common ordering: no common prefix between orderings {current:?} and {ordering:?}"
                        );
                        return None;
                    } else {
                        let Some(ordering) =
                            LexOrdering::new(current.as_ref()[..prefix_len].to_vec())
                        else {
                            log::trace!(
                                "Cannot derive common ordering: common prefix could not be converted into a LexOrdering"
                            );
                            return None;
                        };
                        CurrentOrderingState::SomeOrdering(ordering)
                    }
                }
                (CurrentOrderingState::SomeOrdering(ordering), None)
                | (CurrentOrderingState::NoOrdering, Some(ordering)) => {
                    log::trace!(
                        "Cannot derive common ordering: some files have ordering {ordering:?}, others don't"
                    );
                    return None;
                }
                (CurrentOrderingState::NoOrdering, None) => CurrentOrderingState::NoOrdering,
            };
        }
    }

    match state {
        CurrentOrderingState::SomeOrdering(ordering) => Some(ordering),
        _ => None,
    }
}

async fn list_files_for_scan<'a>(
    source: &'a ListingTableSource,
    ctx: &'a dyn Session,
    filters: &'a [Expr],
    limit: Option<usize>,
) -> datafusion_common::Result<ListFilesResult> {
    let (store, object_store_url) = if let Some((root, _)) = source.config().table_paths.first() {
        let url = &root.url;
        (ctx.runtime_env().object_store(url)?, url.object_store())
    } else {
        return Ok(ListFilesResult {
            file_groups: vec![],
            partitioning: None,
            statistics: Statistics::new_unknown(source.config().schema.file_schema()),
        });
    };

    let store_ref = store.as_ref();
    let path_glob_filter = source.config().path_glob_filter.as_ref();
    let table_paths = &source.config().table_paths;
    let partition_fields = source.config().schema.table_partition_cols();
    let base_path = source
        .config()
        .base_path
        .as_ref()
        .filter(|_| !partition_fields.is_empty());
    let direct_only = source.config().direct_files_only();
    let partition_directories_only = source.config().partition_directories_only;
    let reads_empty_files = source.config().read_format.reads_empty_files();
    let registered = table_paths.iter().any(|(_, values)| values.is_some());
    let partition_schema =
        DFSchema::from_unqualified_fields(partition_fields.clone(), Metadata::new())?;
    // The listing helper inspects the boolean value bit. IS TRUE also tests validity.
    let predicate = datafusion_expr::utils::conjunction(filters.iter().cloned()).map(Expr::is_true);
    let partition_schema = &partition_schema;
    let predicate = predicate.as_slice();
    let (listing_filters, listing_fields) = if base_path.is_some() {
        // List only the selected input paths. Their partition values are relative to basePath.
        (&[][..], &[][..])
    } else {
        (filters, &partition_fields[..])
    };
    let partition_time_zone = source.config().partition_time_zone.as_deref();
    let glob_matcher = table_paths
        .iter()
        .any(|(root, values)| values.is_none() && root.has_alternatives())
        .then(|| {
            GlobPartitionMatcher::try_new(ctx, partition_fields, filters, partition_time_zone)
                .map(Arc::new)
        })
        .transpose()?;
    let meta_fetch_concurrency: usize =
        ctx.config_options().execution.meta_fetch_concurrency.into();
    let file_list = stream::iter(table_paths.iter())
        .map(|(root, registered_values)| {
            let glob_matcher = glob_matcher.clone();
            async move {
                let table_path = &root.url;
                if let Some(values) = registered_values {
                    let files = list_partition_files(table_path, store_ref, path_glob_filter)
                        .await?
                        .try_filter_map(move |object| async move {
                            if (object.size == 0 && !reads_empty_files)
                                || object.location.filename().is_some_and(is_metadata_file)
                            {
                                return Ok(None);
                            }
                            let mut file = PartitionedFile::from(object)
                                .with_table_reference(table_path.get_table_ref().clone());
                            file.partition_values.clone_from(values);
                            Ok(Some(file))
                        })
                        .boxed();
                    return Ok(files);
                }
                if root.has_alternatives() {
                    let matcher = glob_matcher.ok_or_else(|| {
                        datafusion_common::internal_datafusion_err!(
                            "missing glob partition matcher for {table_path}"
                        )
                    })?;
                    // Ordinary directories may precede any Hive column in a URL glob.
                    // Apply partition predicates after resolving the actual leaf path.
                    let files = list_all_files(
                        root,
                        ctx,
                        store_ref,
                        path_glob_filter,
                        partition_directories_only,
                    )
                    .await?
                    .try_filter_map(move |object| {
                        let matcher = Arc::clone(&matcher);
                        async move {
                            if (object.size == 0 && !reads_empty_files)
                                || object.location.filename().is_some_and(is_metadata_file)
                            {
                                return Ok(None);
                            }
                            matcher.match_file(table_path, object)
                        }
                    })
                    .boxed();
                    return Ok(files);
                }
                // Exclude sidecars and hidden files before interpreting their parent directories.
                let include_file = move |location: &object_store::path::Path| {
                    (!direct_only || is_direct_input(table_path, location))
                        && !location.filename().is_some_and(is_metadata_file)
                        && (!partition_directories_only
                            || in_partition_directories(table_path, location))
                        && !has_hidden_path_component(table_path, location)
                        && matches_path_glob_filter(path_glob_filter, location)
                };
                let files = pruned_partition_list_with_fields(
                    ctx,
                    store_ref,
                    table_path,
                    listing_filters,
                    include_file,
                    listing_fields,
                    partition_time_zone,
                )
                .await?;
                let files = if let Some(base_path) = base_path {
                    files
                        .try_filter_map(move |mut file| async move {
                            let Some(values) = file.object_meta.location.parent().and_then(|dir| {
                                base_path.get(&qualified_partition_path(table_path, dir.as_ref()))
                            }) else {
                                return Ok(None);
                            };
                            file.partition_values.clone_from(values);
                            filter_partitioned_file(file, predicate, partition_schema)
                        })
                        .boxed()
                } else if listing_fields.is_empty() && !source.config().recursive_file_lookup {
                    files
                        .and_then(move |file| async move {
                            validate_partition_directory(table_path, &file.object_meta.location)?;
                            Ok(file)
                        })
                        .boxed()
                } else {
                    files.boxed()
                };
                Ok::<_, datafusion_common::DataFusionError>(files)
            }
        })
        .buffered(meta_fetch_concurrency)
        .try_flatten_unordered(meta_fetch_concurrency);

    // Spark enumerates each input separately for a flat table. Partitioned and recursive
    // scans instead work from one list of distinct leaf files.
    let deduplicate = !registered
        && table_paths.len() > 1
        && (source.config().recursive_file_lookup || !partition_fields.is_empty());
    let mut seen = HashSet::new();
    let file_list = file_list.try_filter(|file| {
        future::ready(!deduplicate || seen.insert(file.object_meta.location.clone()))
    });

    let file_schema = source.config().schema.file_schema();
    let statistics = if source.config().collect_stat {
        ScanStatistics::Collect(Arc::new(SchemaFingerprint::from_schema(file_schema)))
    } else {
        ScanStatistics::Unknown(Arc::new(Statistics::new_unknown(file_schema)))
    };
    let files = file_list
        .map(|part_file| async {
            let part_file = part_file?;
            let (statistics, ordering) = match &statistics {
                ScanStatistics::Collect(fingerprint) => {
                    do_collect_statistics_and_ordering(
                        source,
                        ctx,
                        &store,
                        &object_store_url,
                        &part_file,
                        fingerprint,
                    )
                    .await?
                }
                // with_statistics adds partition values using copy-on-write.
                ScanStatistics::Unknown(stats) => (Arc::clone(stats), None),
            };
            Ok(part_file
                .with_statistics(statistics)
                .with_ordering(ordering))
        })
        .boxed()
        .buffer_unordered(meta_fetch_concurrency);

    let (file_group, inexact_stats) =
        get_files_with_limit(files, limit, source.config().collect_stat).await?;

    let threshold = ctx.config_options().optimizer.preserve_file_partitions;

    let mut partitioning = None;
    let file_groups = if threshold > 0 && !partition_fields.is_empty() {
        let (grouped, split_points) = file_group
            .group_by_partition_values_with_split_points(source.config().target_partitions);
        if grouped.len() >= threshold {
            partitioning = output_range_partitioning_from_split_points(
                source.config().schema.table_schema(),
                partition_fields,
                split_points,
            )?;
            grouped
        } else {
            let all_files: Vec<_> = grouped.into_iter().flat_map(|g| g.into_inner()).collect();
            FileGroup::new(all_files).split_files(source.config().target_partitions)
        }
    } else {
        file_group.split_files(source.config().target_partitions)
    };

    let (file_groups, stats) = datafusion_datasource::compute_all_files_statistics(
        file_groups,
        source.config().schema.table_schema().clone(),
        source.config().collect_stat,
        inexact_stats,
    )?;

    Ok(ListFilesResult {
        file_groups,
        statistics: stats,
        partitioning,
    })
}

enum ScanStatistics {
    Collect(Arc<SchemaFingerprint>),
    Unknown(Arc<Statistics>),
}

async fn do_collect_statistics_and_ordering(
    source: &ListingTableSource,
    ctx: &dyn Session,
    store: &Arc<dyn ObjectStore>,
    object_store_url: &ObjectStoreUrl,
    part_file: &PartitionedFile,
    schema_fingerprint: &Arc<SchemaFingerprint>,
) -> datafusion_common::Result<(Arc<Statistics>, Option<LexOrdering>)> {
    let meta = &part_file.object_meta;
    let file_schema = source.config().schema.file_schema();
    let file_statistic_cache = ctx.runtime_env().cache_manager.get_file_statistic_cache();
    let stats_table = file_statistic_cache.as_ref().map(|_| {
        statistics_cache_table_ref(
            part_file.table_reference.as_ref(),
            file_schema.as_ref(),
            source.config().read_format.statistics_field_matching(),
        )
    });

    let cache_statistics = !should_bypass_unvalidated_remote_cache(object_store_url, meta);
    let pre_cache_state = if cache_statistics
        && let (Some(cache), Some(table)) = (file_statistic_cache.as_ref(), stats_table.as_ref())
    {
        let (pre_version, pre_policy, pre_path) =
            try_scoped_path_with_policy(object_store_url, ctx, &meta.location);
        if let Some(path) = pre_path.as_ref() {
            let pre_key = TableScopedPath {
                table: Some(table.clone()),
                // Scope the path by object store and active vended read route.
                path: path.clone(),
            };
            if let Some(cached) = cache.get(&pre_key) {
                // Skip a cached entry whose column count differs to avoid an out-of-bounds panic
                if cached.is_valid_for(meta, schema_fingerprint)
                    && object_meta_matches_cached(&cached.meta, meta)
                    && cached.statistics.column_statistics.len() == file_schema.fields().len()
                {
                    return Ok((Arc::clone(&cached.statistics), cached.ordering.clone()));
                }
            }
        }
        Some((pre_version, pre_policy, pre_path))
    } else {
        None
    };

    let file_meta = source
        .config()
        .read_format
        .infer_file_meta(
            ctx,
            store,
            object_store_url,
            meta,
            source.config().schema.file_schema().clone(),
            source.config().compression,
        )
        .await?;
    let statistics = Arc::new(file_meta.statistics);

    if let (Some(cache), Some(table), Some((pre_version, pre_policy, Some(pre_path)))) =
        (file_statistic_cache.as_ref(), stats_table, pre_cache_state)
    {
        let (post_version, post_policy) =
            read_route_cache_policy_with_version(object_store_url, ctx, &meta.location);
        if can_cache_after_policy_check(pre_version, &pre_policy, post_version, &post_policy) {
            let post_key = TableScopedPath {
                table: Some(table),
                path: pre_path,
            };
            cache.put(
                &post_key,
                CachedFileMetadata::new(
                    meta.clone(),
                    Arc::clone(schema_fingerprint),
                    Arc::clone(&statistics),
                    file_meta.ordering.clone(),
                ),
            );
        }
    }

    Ok((statistics, file_meta.ordering))
}

fn hash_field_for_statistics_cache(
    field: &arrow::datatypes::Field,
    hasher: &mut impl std::hash::Hasher,
) {
    std::hash::Hash::hash(field.name(), hasher);
    std::hash::Hash::hash(&field.data_type().to_string(), hasher);
    std::hash::Hash::hash(&field.is_nullable(), hasher);
    for key in sail_common_datafusion::metadata::TYPE_METADATA_KEYS {
        std::hash::Hash::hash(&field.metadata().get(key), hasher);
    }
    match field.data_type() {
        arrow::datatypes::DataType::Struct(fields) => {
            for child in fields {
                hash_field_for_statistics_cache(child, hasher);
            }
        }
        arrow::datatypes::DataType::List(item)
        | arrow::datatypes::DataType::LargeList(item)
        | arrow::datatypes::DataType::FixedSizeList(item, _)
        | arrow::datatypes::DataType::ListView(item)
        | arrow::datatypes::DataType::LargeListView(item) => {
            hash_field_for_statistics_cache(item, hasher);
        }
        arrow::datatypes::DataType::Map(entries, _) => {
            hash_field_for_statistics_cache(entries, hasher);
        }
        arrow::datatypes::DataType::RunEndEncoded(_, values) => {
            hash_field_for_statistics_cache(values, hasher);
        }
        arrow::datatypes::DataType::Union(fields, _) => {
            for (type_id, child) in fields.iter() {
                std::hash::Hash::hash(&type_id, hasher);
                hash_field_for_statistics_cache(child, hasher);
            }
        }
        _ => {}
    }
}

fn statistics_cache_table_ref(
    table: Option<&datafusion_common::TableReference>,
    schema: &arrow::datatypes::Schema,
    matching: StructFieldMatching,
) -> datafusion_common::TableReference {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();

    std::hash::Hash::hash(&matching, &mut hasher);
    for field in schema.fields() {
        hash_field_for_statistics_cache(field, &mut hasher);
    }

    let table = table
        .map(ToString::to_string)
        .unwrap_or_else(|| "listing".to_string());

    datafusion_common::TableReference::bare(format!(
        "{table}_{:016x}",
        std::hash::Hasher::finish(&hasher)
    ))
}

async fn get_files_with_limit(
    files: impl Stream<Item = datafusion_common::Result<datafusion_datasource::PartitionedFile>>,
    limit: Option<usize>,
    collect_stats: bool,
) -> datafusion_common::Result<(FileGroup, bool)> {
    let mut file_group = FileGroup::default();
    let mut all_files = Box::pin(files.fuse());
    enum ProcessingState {
        ReadingFiles,
        ReachedLimit,
    }

    let mut state = ProcessingState::ReadingFiles;
    let mut num_rows = Precision::Absent;

    while let Some(file_result) = all_files.next().await {
        if matches!(state, ProcessingState::ReachedLimit) {
            break;
        }

        let file = file_result?;

        if collect_stats && let Some(file_stats) = &file.statistics {
            num_rows = if file_group.is_empty() {
                file_stats.num_rows
            } else {
                num_rows.add(&file_stats.num_rows)
            };
        }

        file_group.push(file);

        if let Some(limit) = limit
            && let Precision::Exact(row_count) = num_rows
            && row_count > limit
        {
            state = ProcessingState::ReachedLimit;
        }
    }

    let inexact_stats = all_files.next().await.is_some();
    Ok((file_group, inexact_stats))
}

#[expect(clippy::unwrap_used)]
#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::execution::cache::Cache;
    use datafusion::execution::cache::cache_manager::CacheManagerConfig;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion_common::parsers::CompressionTypeVariant;
    use datafusion_common::stats::Precision;
    use datafusion_common::{Constraints, ScalarValue};
    use datafusion_datasource::{PartitionedFile, TableSchema};
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectMeta, ObjectStoreExt, PutPayload};
    use sail_cache::file_statistics_cache::MokaFileStatisticsCache;

    use super::*;
    use crate::formats::parquet::ParquetFormatFactory;
    use crate::listing::source::FormatFactory;
    use crate::listing::table::ListingTableSourceConfig;

    #[test]
    fn repeated_scans_share_metadata_without_retaining_plans() -> datafusion_common::Result<()> {
        use datafusion::datasource::physical_plan::ParquetSource;
        use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
        use sail_common_datafusion::scan::ParquetRowGroup;

        let planner = ListingPhysicalPlanner::default();
        let root = ListingTableUrl::parse("memory:///table/")?;
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let build = |value, offset, version: &str| {
            let mut stats = Statistics::new_unknown(&schema);
            stats.column_statistics[0].min_value =
                Precision::Exact(ScalarValue::Int64(Some(value)));
            let mut file =
                PartitionedFile::new("table/a.parquet", 100).with_statistics(Arc::new(stats));
            file.object_meta.version = Some(version.into());
            file.extensions.insert(ParquetScanMetadata {
                row_groups: vec![ParquetRowGroup {
                    offset,
                    compressed_size: 10,
                    num_rows: 1,
                }],
            });
            let source = ParquetSource::new(TableSchema::from(Arc::clone(&schema)));
            let config = FileScanConfigBuilder::new(root.object_store(), Arc::new(source))
                .with_file_group(FileGroup::new(vec![file]))
                .build();
            planner.build_scan(&root, config)
        };
        fn file(plan: &DataSourceExec) -> &PartitionedFile {
            &plan
                .data_source()
                .downcast_ref::<FileScanConfig>()
                .unwrap()
                .file_groups[0][0]
        }
        let first = build(1, 4, "a");
        let weak = Arc::downgrade(&first);
        for (plan, same_stats, same_groups) in [
            (build(1, 4, "a"), true, true),
            (build(9, 4, "a"), false, true),
            (build(1, 5, "a"), true, false),
            (build(1, 4, "b"), false, false),
        ] {
            assert!(!Arc::ptr_eq(&first, &plan));
            let a = file(&first);
            let b = file(&plan);
            assert_eq!(
                Arc::ptr_eq(
                    a.statistics.as_ref().unwrap(),
                    b.statistics.as_ref().unwrap()
                ),
                same_stats
            );
            assert_eq!(
                std::ptr::eq(
                    a.extensions.get::<ParquetScanMetadata>().unwrap(),
                    b.extensions.get::<ParquetScanMetadata>().unwrap()
                ),
                same_groups
            );
        }
        drop(first);
        assert!(weak.upgrade().is_none());
        let fresh = build(9, 5, "b");
        assert_eq!(
            file(&fresh).statistics.as_ref().unwrap().column_statistics[0].min_value,
            Precision::Exact(ScalarValue::Int64(Some(9)))
        );
        Ok(())
    }

    #[test]
    fn statistics_preserve_timestamp_time_zones() {
        let schema = Schema::new(vec![Field::new("t", DataType::Int64, true)]);
        let make_stats = |zone: &str| {
            let mut stats = Statistics::new_unknown(&schema);
            stats.column_statistics[0].max_value = Precision::Exact(
                ScalarValue::TimestampMicrosecond(Some(0), Some(zone.into())),
            );
            stats
        };
        assert!(!same_statistic_types(
            &make_stats("UTC"),
            &make_stats("Asia/Tokyo")
        ));
    }

    fn parquet_single_int64(value: i64) -> Vec<u8> {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![value])) as ArrayRef],
        )
        .unwrap();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        buf
    }

    #[tokio::test]
    async fn file_statistics_cache_validates_etag_version_and_bypasses_unvalidated_remote()
    -> datafusion_common::Result<()> {
        let bytes_1 = parquet_single_int64(1);
        let bytes_9 = parquet_single_int64(9);
        assert_eq!(bytes_1.len(), bytes_9.len());

        let stats_cache = Arc::new(MokaFileStatisticsCache::new(None, Some(128)));
        let runtime = RuntimeEnvBuilder::new()
            .with_cache_manager(
                CacheManagerConfig::default().with_file_statistics_cache(Some(stats_cache.clone())),
            )
            .build_arc()?;
        let url = ObjectStoreUrl::parse("s3://bucket/")?;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        runtime.register_object_store(url.as_ref(), Arc::clone(&store));
        let ctx = SessionContext::new_with_config_rt(SessionConfig::new(), runtime);
        let state = ctx.state();

        let file_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let fingerprint = Arc::new(SchemaFingerprint::from_schema(&file_schema));
        let table_schema = TableSchema::from(file_schema);
        let read_format = Arc::new(ParquetFormatFactory::read(&state, Vec::new())?);
        let config = ListingTableSourceConfig {
            output_projection: None,
            base_path: None,
            table_paths: Vec::new(),
            recursive_file_lookup: false,
            schema: table_schema,
            constraints: Constraints::default(),
            file_sort_order: Vec::new(),
            collect_stat: true,
            target_partitions: 1,
            read_format,
            partition_directories_only: false,
            path_glob_filter: None,
            partition_time_zone: None,
            compression: CompressionTypeVariant::UNCOMPRESSED,
        };
        let source = ListingTableSource::try_new(config)?;
        let path = Path::from("warehouse/t/part-0.parquet");
        let fixed_mtime = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .into();

        // 1. Same-second, same-size overwrite with new e_tag invalidates cached statistics.
        store
            .put(&path, PutPayload::from(bytes_1.clone()))
            .await
            .unwrap();
        let meta_e1 = ObjectMeta {
            location: path.clone(),
            last_modified: fixed_mtime,
            size: bytes_1.len() as u64,
            e_tag: Some("etag-1".to_string()),
            version: None,
        };
        let (stats_1, _) = do_collect_statistics_and_ordering(
            &source,
            &state,
            &store,
            &url,
            &PartitionedFile::from(meta_e1.clone()),
            &fingerprint,
        )
        .await?;
        assert_eq!(
            stats_1.column_statistics[0].min_value,
            Precision::Exact(ScalarValue::Int64(Some(1)))
        );

        store
            .put(&path, PutPayload::from(bytes_9.clone()))
            .await
            .unwrap();
        let meta_e2 = ObjectMeta {
            e_tag: Some("etag-2".to_string()),
            ..meta_e1.clone()
        };
        let (stats_2, _) = do_collect_statistics_and_ordering(
            &source,
            &state,
            &store,
            &url,
            &PartitionedFile::from(meta_e2),
            &fingerprint,
        )
        .await?;
        assert_eq!(
            stats_2.column_statistics[0].min_value,
            Precision::Exact(ScalarValue::Int64(Some(9)))
        );

        // 2. Same-second, same-size overwrite with new version invalidates cached statistics.
        store
            .put(&path, PutPayload::from(bytes_1.clone()))
            .await
            .unwrap();
        let meta_v1 = ObjectMeta {
            e_tag: None,
            version: Some("v1".to_string()),
            ..meta_e1.clone()
        };
        let (stats_v1, _) = do_collect_statistics_and_ordering(
            &source,
            &state,
            &store,
            &url,
            &PartitionedFile::from(meta_v1),
            &fingerprint,
        )
        .await?;
        assert_eq!(
            stats_v1.column_statistics[0].min_value,
            Precision::Exact(ScalarValue::Int64(Some(1)))
        );

        store
            .put(&path, PutPayload::from(bytes_9.clone()))
            .await
            .unwrap();
        let meta_v2 = ObjectMeta {
            e_tag: None,
            version: Some("v2".to_string()),
            ..meta_e1.clone()
        };
        let (stats_v2, _) = do_collect_statistics_and_ordering(
            &source,
            &state,
            &store,
            &url,
            &PartitionedFile::from(meta_v2),
            &fingerprint,
        )
        .await?;
        assert_eq!(
            stats_v2.column_statistics[0].min_value,
            Precision::Exact(ScalarValue::Int64(Some(9)))
        );

        // 3. Unvalidated remote ObjectMeta (no e_tag and no version) bypasses the cache.
        stats_cache.clear();
        let meta_unvalidated = ObjectMeta {
            e_tag: None,
            version: None,
            ..meta_e1
        };
        store.put(&path, PutPayload::from(bytes_1)).await.unwrap();
        let (stats_u1, _) = do_collect_statistics_and_ordering(
            &source,
            &state,
            &store,
            &url,
            &PartitionedFile::from(meta_unvalidated.clone()),
            &fingerprint,
        )
        .await?;
        assert_eq!(
            stats_u1.column_statistics[0].min_value,
            Precision::Exact(ScalarValue::Int64(Some(1)))
        );
        assert_eq!(stats_cache.len(), 0);

        store.put(&path, PutPayload::from(bytes_9)).await.unwrap();
        let (stats_u2, _) = do_collect_statistics_and_ordering(
            &source,
            &state,
            &store,
            &url,
            &PartitionedFile::from(meta_unvalidated),
            &fingerprint,
        )
        .await?;
        assert_eq!(
            stats_u2.column_statistics[0].min_value,
            Precision::Exact(ScalarValue::Int64(Some(9)))
        );
        assert_eq!(stats_cache.len(), 0);

        Ok(())
    }
}
