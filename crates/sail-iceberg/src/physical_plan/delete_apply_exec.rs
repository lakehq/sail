// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex, Weak};

use async_stream::try_stream;
use async_trait::async_trait;
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, StructArray, make_array};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, ParquetRowSelection};
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfig, FileScanConfigBuilder, FileSource, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::context::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, DynamicFilterTracking, InListExpr,
    IsNotNullExpr, IsNullExpr, Literal, NotExpr,
};
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterDescription, ChildPushdownResult, FilterDescription, FilterPushdownPhase,
    FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, Distribution, ExecutionPlan,
    ExecutionPlanProperties, Partitioning, PlanProperties, ReplaceChildrenOptions,
    SendableRecordBatchStream, replace_children_if_necessary,
};
use datafusion_common::stats::Precision;
use datafusion_common::{DataFusionError, Result};
use futures::stream::{self, StreamExt, TryStreamExt};
use object_store::path::Path as ObjectPath;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use parquet::schema::types::SchemaDescriptor;
use roaring::RoaringTreemap;
use sail_common_datafusion::input_file::{
    InputFileMetadata, expression_references_input_file_metadata,
    project_input_file_metadata_stream, projection_references_input_file_metadata,
};
use sail_common_datafusion::scan::ObjectStoreParquetReader;
use url::Url;

use crate::datasource::pruning::{
    DataFilePruneMeta, is_iceberg_pruning_always_true, prune_iceberg_files_by_physical_predicate,
};
use crate::datasource::type_converter::iceberg_field_id;
use crate::io::StoreContext;
use crate::physical_plan::merge_metadata_exec::IcebergMergeMetadataExec;
use crate::row_level_metadata::parquet_row_position_field;
use crate::spec::delete_index::{EqualityDeleteFile, PositionDeleteFile};
use crate::spec::{DataFileFormat, Schema as IcebergSchema};

/// Column name used in Iceberg position-delete files for the target data-file path.
const POS_DELETE_FILE_PATH_COL: &str = "file_path";
/// Column name used in Iceberg position-delete files for the row position.
const POS_DELETE_POS_COL: &str = "pos";
const MAX_SELECTION_RUNS: usize = 4096;

/// Bound selector memory for fragmented deletes; the bitmap filter handles the rest.
fn live_row_selection(positions: &RoaringTreemap, rows: usize) -> Option<RowSelection> {
    if positions
        .max()
        .is_some_and(|position| position >= rows as u64)
    {
        return None;
    }
    if positions.len() == rows as u64 {
        return Some(RowSelection::from(vec![RowSelector::skip(rows)]));
    }
    let mut selectors = Vec::new();
    let mut offset = 0;
    let mut deleted = positions.iter().peekable();
    while let Some(start) = deleted.next() {
        let start = start as usize;
        if start > offset {
            selectors.push(RowSelector::select(start - offset));
        }
        let mut end = start + 1;
        while deleted.peek().is_some_and(|next| *next == end as u64) {
            deleted.next();
            end += 1;
        }
        selectors.push(RowSelector::skip(end - start));
        if selectors.len() > MAX_SELECTION_RUNS {
            return None;
        }
        offset = end;
    }
    if offset < rows {
        selectors.push(RowSelector::select(rows - offset));
    }
    Some(RowSelection::from(selectors))
}

fn select_live_parquet_rows(
    input: &Arc<dyn ExecutionPlan>,
    positions: &RoaringTreemap,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    // Delegated downcasts expose the wrapped plan, but replacing children acts
    // on the wrapper. Traverse and rebuild its actual child to retain both.
    let child = if let Some(delegate) = input.downcast_delegate() {
        let children = input.children();
        let [child] = children.as_slice() else {
            return Ok(None);
        };
        if !std::ptr::addr_eq(delegate, child.as_ref()) {
            return Ok(None);
        }
        Some(Arc::clone(child))
    } else {
        // Metadata uses the reader's physical positions, including after skips.
        input
            .downcast_ref::<ProjectionExec>()
            .map(|projection| Arc::clone(projection.input()))
            .or_else(|| {
                input
                    .downcast_ref::<IcebergMergeMetadataExec>()
                    .map(|metadata| Arc::clone(metadata.input()))
            })
    };
    if let Some(child) = child {
        return select_live_parquet_rows(&child, positions)?
            .map(|selected| {
                Arc::clone(input).replace_children(
                    vec![selected],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )
            })
            .transpose();
    }
    let Some(scan) = input.downcast_ref::<DataSourceExec>() else {
        return Ok(None);
    };
    let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
        return Ok(None);
    };
    if !config.file_source.is::<ParquetSource>()
        || config.file_source.filter().is_some_and(|filter| {
            matches!(
                DynamicFilterTracking::classify(&filter),
                DynamicFilterTracking::Watching(_)
            )
        })
        || config.limit.is_some()
    {
        return Ok(None);
    }
    let [group] = config.file_groups.as_slice() else {
        return Ok(None);
    };
    let [file] = group.files() else {
        return Ok(None);
    };
    if file.range.is_some()
        || file.extensions.get::<ParquetRowSelection>().is_some()
        || file.extensions.get::<ParquetAccessPlan>().is_some()
    {
        return Ok(None);
    }
    let Some(Precision::Exact(rows)) = file.statistics.as_ref().map(|stats| stats.num_rows) else {
        return Ok(None);
    };
    let Some(selection) = live_row_selection(positions, rows) else {
        return Ok(None);
    };
    let mut file = file.clone();
    file.extensions.insert(ParquetRowSelection::new(selection));
    let mut config = config.clone();
    config.file_groups = vec![FileGroup::from(vec![file])];
    Ok(Some(Arc::new(
        scan.clone().with_data_source(Arc::new(config)),
    )))
}

/// When `select_live_parquet_rows` cannot materialize a `ParquetRowSelection` (e.g. unknown
/// row count, >4096 fragmented runs, or an active `Watching` dynamic filter), ensure that any
/// pushed `ParquetSource` predicate cannot shift `row_offset` relative to physical positions.
///
/// For a direct `DataSourceExec(ParquetSource)`, we attach Parquet's virtual `RowNumber` column
/// and disable `RowFilter` (`with_pushdown_filters(false)`), keeping RowGroup statistics pruning
/// active while reading exact physical row indices. For wrapped plans, we strip the inner
/// `ParquetSource` filter so physical positions remain contiguous from 0. In both cases,
/// `IcebergDeleteApplyExec` evaluates `self.predicate` after applying deletes.
fn prepare_fallback_position_scan(
    input: &Arc<dyn ExecutionPlan>,
) -> Result<(Arc<dyn ExecutionPlan>, Option<usize>, bool)> {
    let mut has_parquet_filter = false;
    input.apply(|plan| {
        if let Some(scan) = plan.downcast_ref::<DataSourceExec>()
            && let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>()
            && config.file_source.is::<ParquetSource>()
            && config.file_source.filter().is_some()
        {
            has_parquet_filter = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if !has_parquet_filter {
        return Ok((Arc::clone(input), None, false));
    }

    if let Some(scan) = input.downcast_ref::<DataSourceExec>()
        && let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>()
        && let Some(parquet) = config.file_source.downcast_ref::<ParquetSource>()
    {
        let orig_table_schema = parquet.table_schema();
        let pos_field = parquet_row_position_field(orig_table_schema.table_schema().as_ref());
        let mut virtual_cols = orig_table_schema.virtual_columns().to_vec();
        let pos_table_idx = orig_table_schema.table_schema().fields().len();
        virtual_cols.push(pos_field);
        let new_table_schema = TableSchema::builder(Arc::clone(orig_table_schema.file_schema()))
            .with_table_partition_cols(orig_table_schema.table_partition_cols().to_vec())
            .with_virtual_columns(virtual_cols)
            .build();
        let mut new_parquet = ParquetSource::new(new_table_schema.clone())
            .with_table_parquet_options(parquet.table_parquet_options().clone());
        if let Some(factory) = parquet.parquet_file_reader_factory() {
            new_parquet = new_parquet.with_parquet_file_reader_factory(Arc::clone(factory));
        }
        if let Some(filter) = parquet.filter() {
            new_parquet = new_parquet.with_predicate(filter);
        }
        new_parquet = new_parquet.with_pushdown_filters(false);

        let mut proj_exprs = match parquet.projection() {
            Some(proj) => proj.as_ref().to_vec(),
            None => ProjectionExprs::from_indices(
                &(0..pos_table_idx).collect::<Vec<_>>(),
                orig_table_schema.table_schema(),
            )
            .as_ref()
            .to_vec(),
        };
        let pos_output_idx = proj_exprs.len();
        let pos_name = new_table_schema
            .table_schema()
            .field(pos_table_idx)
            .name()
            .clone();
        proj_exprs.push(datafusion::physical_expr::projection::ProjectionExpr::new(
            Arc::new(Column::new(&pos_name, pos_table_idx)),
            pos_name,
        ));
        let Some(projected_source) =
            new_parquet.try_pushdown_projection(&ProjectionExprs::new(proj_exprs))?
        else {
            let stripped = strip_parquet_filters_in_plan(input)?;
            return Ok((stripped, None, true));
        };

        let new_stats = datafusion_common::Statistics::new_unknown(
            projected_source.table_schema().table_schema(),
        );
        let new_config = FileScanConfigBuilder::from(config.clone())
            .with_source(projected_source)
            .with_statistics(new_stats)
            .build();
        let new_scan: Arc<dyn ExecutionPlan> =
            Arc::new(scan.clone().with_data_source(Arc::new(new_config)));
        return Ok((new_scan, Some(pos_output_idx), true));
    }

    let stripped = strip_parquet_filters_in_plan(input)?;
    Ok((stripped, None, true))
}

fn strip_parquet_filters_in_plan(plan: &Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    if let Some(scan) = plan.downcast_ref::<DataSourceExec>()
        && let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>()
        && let Some(parquet) = config.file_source.downcast_ref::<ParquetSource>()
        && parquet.filter().is_some()
    {
        let mut clean_parquet = ParquetSource::new(parquet.table_schema().clone())
            .with_table_parquet_options(parquet.table_parquet_options().clone());
        if let Some(factory) = parquet.parquet_file_reader_factory() {
            clean_parquet = clean_parquet.with_parquet_file_reader_factory(Arc::clone(factory));
        }
        let clean_source: Arc<dyn FileSource> = match parquet.projection() {
            Some(proj) => clean_parquet
                .try_pushdown_projection(proj)?
                .unwrap_or_else(|| Arc::new(clean_parquet)),
            None => Arc::new(clean_parquet),
        };
        let new_config = FileScanConfigBuilder::from(config.clone())
            .with_source(clean_source)
            .build();
        return Ok(Arc::new(
            scan.clone().with_data_source(Arc::new(new_config)),
        ));
    }
    let children = plan.children();
    if children.is_empty() {
        return Ok(Arc::clone(plan));
    }
    let new_children = children
        .into_iter()
        .map(strip_parquet_filters_in_plan)
        .collect::<Result<Vec<_>>>()?;
    replace_children_if_necessary(Arc::clone(plan), new_children)
}

#[derive(Debug, Clone)]
pub struct IcebergDeleteApplyExec {
    /// Child plan: a scan of a single data file.
    input: Arc<dyn ExecutionPlan>,
    /// Absolute path of the data file this node is filtering.
    ///
    /// Used to narrow position-delete rows: `file_path == data_file_path` and, for
    /// partition-scoped position deletes, to identify positions relevant to this file.
    data_file_path: String,
    /// Applicable position-delete read descriptors.
    positional_deletes: Vec<PositionDeleteFile>,
    /// Applicable equality-delete read descriptors.
    equality_deletes: Vec<EqualityDeleteFile>,
    /// Table root URL for resolving delete-file paths via the object store.
    table_url: String,
    /// Iceberg schema used to map equality-delete `equality_ids` (field ids) to
    /// column names.
    iceberg_schema: IcebergSchema,
    output_schema: SchemaRef,
    input_file_projection: Option<ProjectionExprs>,
    /// Optional manifest-level file bounds/partition metadata for Tier 1 skipping.
    prune_meta: Option<DataFilePruneMeta>,
    /// Optional pushed predicate over `self.input.schema()` for Tier 1 skipping and fallback filtering.
    predicate: Option<Arc<dyn PhysicalExpr>>,
    /// Shared equality-delete cache across files in the same scan.
    eq_delete_cache: Arc<EqualityDeleteCache>,
    /// Cached plan properties (derived from the child's schema).
    cache: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl IcebergDeleteApplyExec {
    fn compute_properties(
        input: &Arc<dyn ExecutionPlan>,
        equivalence_properties: datafusion::physical_expr::EquivalenceProperties,
    ) -> Arc<PlanProperties> {
        Arc::new(PlanProperties::new(
            equivalence_properties,
            Partitioning::UnknownPartitioning(1),
            input.pipeline_behavior(),
            input.boundedness(),
        ))
    }

    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        data_file_path: String,
        positional_deletes: Vec<PositionDeleteFile>,
        equality_deletes: Vec<EqualityDeleteFile>,
        table_url: String,
        iceberg_schema: IcebergSchema,
    ) -> Self {
        let input_partitions =
            datafusion::physical_plan::ExecutionPlanProperties::output_partitioning(&input)
                .partition_count();
        if input_partitions != 1 {
            log::warn!(
                "IcebergDeleteApplyExec: child scan has {} partitions; \
                 positional deletes may be incorrect",
                input_partitions
            );
        }
        let output_schema = input.schema();
        let cache = Self::compute_properties(&input, input.equivalence_properties().clone());
        Self {
            input,
            data_file_path,
            positional_deletes,
            equality_deletes,
            table_url,
            iceberg_schema,
            output_schema,
            input_file_projection: None,
            prune_meta: None,
            predicate: None,
            eq_delete_cache: Arc::new(EqualityDeleteCache::default()),
            cache,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    pub(crate) fn with_equality_delete_cache(mut self, cache: Arc<EqualityDeleteCache>) -> Self {
        self.eq_delete_cache = cache;
        self
    }

    pub fn prune_meta(&self) -> Option<&DataFilePruneMeta> {
        self.prune_meta.as_ref()
    }

    pub fn with_prune_meta(mut self, prune_meta: Option<DataFilePruneMeta>) -> Self {
        self.prune_meta = prune_meta;
        self
    }

    pub fn predicate(&self) -> Option<&Arc<dyn PhysicalExpr>> {
        self.predicate.as_ref()
    }

    pub fn with_predicate(mut self, predicate: Option<Arc<dyn PhysicalExpr>>) -> Self {
        self.predicate = predicate;
        self
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }
    pub fn data_file_path(&self) -> &str {
        &self.data_file_path
    }
    pub fn positional_deletes(&self) -> &[PositionDeleteFile] {
        &self.positional_deletes
    }
    pub fn equality_deletes(&self) -> &[EqualityDeleteFile] {
        &self.equality_deletes
    }
    pub fn table_url(&self) -> &str {
        &self.table_url
    }
    pub fn iceberg_schema(&self) -> &IcebergSchema {
        &self.iceberg_schema
    }

    pub fn input_file_projection(&self) -> Option<&ProjectionExprs> {
        self.input_file_projection.as_ref()
    }

    pub fn with_input_file_projection(
        mut self,
        projection: Option<ProjectionExprs>,
    ) -> Result<Self> {
        self.output_schema = match &projection {
            Some(projection) => Arc::new(projection.project_schema(self.input.schema().as_ref())?),
            None => self.input.schema(),
        };
        self.input_file_projection = projection;
        self.cache = self.projected_properties()?;
        Ok(self)
    }

    fn projected_properties(&self) -> Result<Arc<PlanProperties>> {
        let properties = self.input.equivalence_properties();
        let properties = match &self.input_file_projection {
            Some(projection) => properties.project(
                &projection.projection_mapping(&self.input.schema())?,
                Arc::clone(&self.output_schema),
            ),
            None => properties.clone(),
        };
        Ok(Self::compute_properties(&self.input, properties))
    }

    fn input_file_metadata(&self) -> Result<InputFileMetadata> {
        let mut metadata = None;
        self.input.apply(|plan| {
            if let Some(scan) = plan.downcast_ref::<DataSourceExec>()
                && let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>()
                && let Some(file) = config
                    .file_groups
                    .iter()
                    .flat_map(|group| group.files())
                    .next()
            {
                metadata = Some(InputFileMetadata::try_new(&config.object_store_url, file)?);
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        metadata.ok_or_else(|| {
            DataFusionError::Internal(format!(
                "IcebergDeleteApplyExec could not find file metadata for {}",
                self.data_file_path
            ))
        })
    }
}

impl DisplayAs for IcebergDeleteApplyExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(
                    f,
                    "IcebergDeleteApplyExec: data_file={}, pos_deletes={}, eq_deletes={}",
                    self.data_file_path,
                    self.positional_deletes.len(),
                    self.equality_deletes.len()
                )
            }
        }
    }
}

#[async_trait]
impl ExecutionPlan for IcebergDeleteApplyExec {
    fn name(&self) -> &str {
        "IcebergDeleteApplyExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output_schema)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        datafusion::physical_plan::apply_expression_roots(
            self.predicate.iter().chain(
                self.input_file_projection
                    .iter()
                    .flat_map(|projection| projection.iter().map(|expression| &expression.expr)),
            ),
            f,
        )
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        // Advertising order preservation allows sort pushdown, but positional
        // filtering may fall back to counting rows in physical file order.
        vec![self.positional_deletes.is_empty()]
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(
                "IcebergDeleteApplyExec requires exactly one child".to_string(),
            ));
        }
        let mut cloned = (*self).clone();
        cloned.input = children[0].clone();
        cloned.output_schema = match &cloned.input_file_projection {
            Some(projection) => {
                Arc::new(projection.project_schema(cloned.input.schema().as_ref())?)
            }
            None => cloned.input.schema(),
        };
        cloned.cache = cloned.projected_properties()?;
        Ok(Arc::new(cloned))
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if self.input_file_projection.is_none()
            && !projection_references_input_file_metadata(projection.projection_expr())
        {
            return Ok(None);
        }
        let projection = match &self.input_file_projection {
            Some(current) => current.try_merge(projection.projection_expr())?,
            None => projection.projection_expr().clone(),
        };
        Ok(Some(Arc::new(
            self.clone().with_input_file_projection(Some(projection))?,
        )))
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &datafusion::config::ConfigOptions,
    ) -> Result<FilterDescription> {
        if parent_filters.is_empty() || plan_contains_merge_metadata(&self.input)? {
            return Ok(FilterDescription::new()
                .with_child(ChildFilterDescription::all_unsupported(&parent_filters)));
        }

        let input_schema = self.input.schema();
        let has_row_deletes =
            !self.equality_deletes.is_empty() || !self.positional_deletes.is_empty();
        let mut safe_self_filters = Vec::new();
        for filter in &parent_filters {
            if let Some(mapped) = map_and_validate_delete_apply_filter(
                filter,
                self.input_file_projection.as_ref(),
                &input_schema,
                &self.iceberg_schema,
                has_row_deletes,
            )? {
                safe_self_filters.push(mapped);
            }
        }
        Ok(FilterDescription::new().with_child(
            ChildFilterDescription::all_unsupported(&parent_filters)
                .with_self_filters(safe_self_filters),
        ))
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &datafusion::config::ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        if child_pushdown_result.parent_filters.is_empty()
            || plan_contains_merge_metadata(&self.input)?
        {
            return Ok(FilterPushdownPropagation::if_all(child_pushdown_result));
        }

        let input_schema = self.input.schema();
        let has_row_deletes =
            !self.equality_deletes.is_empty() || !self.positional_deletes.is_empty();
        let existing_conjuncts: Vec<Arc<dyn PhysicalExpr>> = self
            .predicate
            .as_ref()
            .map(|p| {
                datafusion::physical_expr::utils::split_conjunction(p)
                    .into_iter()
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();

        let mut accepted = Vec::new();
        for item in &child_pushdown_result.parent_filters {
            if !matches!(item.all(), PushedDown::Yes) {
                // In Post phase, dynamic filters on ParquetSource may still report PushedDown::No
                // or Yes depending on exactness; if mapped is valid for MoR, still record it for
                // Tier 1 file + delete-file skipping!
                let Some(mapped) = map_and_validate_delete_apply_filter(
                    &item.filter,
                    self.input_file_projection.as_ref(),
                    &input_schema,
                    &self.iceberg_schema,
                    has_row_deletes,
                )?
                else {
                    continue;
                };
                if !existing_conjuncts
                    .iter()
                    .chain(accepted.iter())
                    .any(|e| e.as_ref() == mapped.as_ref())
                {
                    accepted.push(mapped);
                }
                continue;
            }
            if let Some(mapped) = map_and_validate_delete_apply_filter(
                &item.filter,
                self.input_file_projection.as_ref(),
                &input_schema,
                &self.iceberg_schema,
                has_row_deletes,
            )? && !existing_conjuncts
                .iter()
                .chain(accepted.iter())
                .any(|e| e.as_ref() == mapped.as_ref())
            {
                accepted.push(mapped);
            }
        }

        let propagation = FilterPushdownPropagation::if_all(child_pushdown_result);
        if accepted.is_empty() {
            return Ok(propagation);
        }

        let combined = match &self.predicate {
            Some(existing) => datafusion::physical_expr::conjunction(
                std::iter::once(Arc::clone(existing)).chain(accepted),
            ),
            None => datafusion::physical_expr::conjunction(accepted),
        };
        let mut updated = self.clone();
        updated.predicate = Some(combined);
        Ok(FilterPushdownPropagation {
            filters: propagation.filters,
            updated_node: Some(Arc::new(updated)),
        })
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "IcebergDeleteApplyExec only supports partition 0, got {partition}"
            )));
        }

        let data_schema = self.input.schema();
        let output_schema = self.schema();
        let input_file_projection = self.input_file_projection.clone();
        let input_file_metadata = input_file_projection
            .as_ref()
            .map(|_| self.input_file_metadata())
            .transpose()?;
        let input = Arc::clone(&self.input);
        let selections =
            MetricBuilder::new(&self.metrics).counter("position_delete_row_selections", partition);
        let fallbacks =
            MetricBuilder::new(&self.metrics).counter("position_delete_fallbacks", partition);
        let rg_pruned =
            MetricBuilder::new(&self.metrics).counter("parquet_row_groups_pruned", partition);
        let data_file_path = self.data_file_path.clone();
        let positional_deletes = self.positional_deletes.clone();
        let equality_deletes = self.equality_deletes.clone();
        let table_url = self.table_url.clone();
        let iceberg_schema = self.iceberg_schema.clone();
        let prune_meta = self.prune_meta.clone();
        let predicate = self.predicate.clone();
        let eq_delete_cache = Arc::clone(&self.eq_delete_cache);
        let schema_for_adapter = Arc::clone(&data_schema);

        let stream = try_stream! {
            // Tier 1: Zero-I/O whole-file + delete-file skip when manifest bounds/partition
            // tuple disprove the static or dynamic predicate!
            if let (Some(meta), Some(pred)) = (&prune_meta, &predicate)
                && !is_iceberg_pruning_always_true(&data_schema, pred)
            {
                let keep =
                    prune_iceberg_files_by_physical_predicate(&[Some(meta)], &data_schema, pred)?;
                if keep == [false] {
                    return;
                }
            }

            let parsed_table_url = Url::parse(&table_url)
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            let base_store = context
                .runtime_env()
                .object_store_registry
                .get_store(&parsed_table_url)
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            let store_ctx = StoreContext::new(base_store, &parsed_table_url)?;
            let metadata_size_hint = context
                .session_config()
                .options()
                .execution
                .parquet
                .metadata_size_hint;

            let mut deleted_positions = load_deleted_positions(
                &store_ctx,
                &positional_deletes,
                &data_file_path,
                metadata_size_hint,
            )
            .await?;

            // Materialize selections at the execution site, after worker decoding.
            let (input, fallback_pos_col, evaluate_post_filter) = if !deleted_positions.is_empty() {
                if let Some(selected) = select_live_parquet_rows(&input, &deleted_positions)? {
                    selections.add(1);
                    deleted_positions.clear();
                    (selected, None, false)
                } else {
                    fallbacks.add(1);
                    prepare_fallback_position_scan(&input)?
                }
            } else {
                (input, None, false)
            };

            // Equality field IDs may differ between delete files, so each file is
            // loaded and matched independently (with concurrent fetching and caching across files).
            let fetch_concurrency: usize = context
                .session_config()
                .options()
                .execution
                .meta_fetch_concurrency
                .into();
            let loaded_equality_deletes = load_equality_deletes_cached(
                &table_url,
                &store_ctx,
                &equality_deletes,
                &iceberg_schema,
                metadata_size_hint,
                fetch_concurrency,
                &eq_delete_cache,
                context.memory_pool(),
            )
            .await?;

            let mut row_offset: u64 = 0;
            let mut stream = input.execute(0, Arc::clone(&context))?;
            while let Some(batch) = stream.try_next().await? {
                if deleted_positions.is_empty() && loaded_equality_deletes.is_empty() {
                    yield batch;
                    continue;
                }
                let batch_row_count = batch.num_rows() as u64;
                let mask = compute_delete_mask_with_positions(
                    &batch,
                    fallback_pos_col,
                    row_offset,
                    &deleted_positions,
                    &loaded_equality_deletes,
                )?;
                row_offset += batch_row_count;
                let mut filtered_batch = filter_record_batch(&batch, &mask)
                    .map_err(|error| DataFusionError::ArrowError(Box::new(error), None))?;
                if let Some(pos_idx) = fallback_pos_col {
                    let keep_cols: Vec<usize> = (0..pos_idx).collect();
                    filtered_batch = filtered_batch
                        .project(&keep_cols)
                        .map_err(|error| DataFusionError::ArrowError(Box::new(error), None))?;
                }
                if evaluate_post_filter
                    && filtered_batch.num_rows() > 0
                    && let Some(pred) = &predicate
                {
                    let pred_mask = pred
                        .evaluate(&filtered_batch)?
                        .into_array(filtered_batch.num_rows())?;
                    if let Some(bool_mask) = pred_mask
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::BooleanArray>()
                    {
                        filtered_batch = filter_record_batch(&filtered_batch, bool_mask)
                            .map_err(|error| DataFusionError::ArrowError(Box::new(error), None))?;
                    }
                }
                if filtered_batch.num_rows() > 0 {
                    yield filtered_batch;
                }
            }
            let _ = input.apply(|node| {
                if let Some(m) = node.metrics()
                    && let Some(datafusion::physical_plan::metrics::MetricValue::PruningMetrics {
                        pruning_metrics,
                        ..
                    }) = m.sum_by_name("row_groups_pruned_statistics")
                {
                    rg_pruned.add(pruning_metrics.pruned());
                }
                Ok(TreeNodeRecursion::Continue)
            });
        };

        let filtered = Box::pin(RecordBatchStreamAdapter::new(
            schema_for_adapter,
            Box::pin(stream),
        ));
        match (input_file_projection, input_file_metadata) {
            (Some(projection), Some(metadata)) => {
                project_input_file_metadata_stream(filtered, &projection, &metadata)
            }
            _ => Ok(Box::pin(RecordBatchStreamAdapter::new(
                output_schema,
                filtered,
            ))),
        }
    }
}

/// Load all applicable position-delete rows for the target data file.
pub(crate) async fn load_deleted_positions(
    store_ctx: &StoreContext,
    delete_files: &[PositionDeleteFile],
    data_file_path: &str,
    metadata_size_hint: Option<usize>,
) -> Result<RoaringTreemap> {
    if delete_files.is_empty() {
        return Ok(RoaringTreemap::new());
    }

    let mut deleted_positions = RoaringTreemap::new();
    for delete_file in delete_files {
        let (file_path, file_size) = match delete_file {
            PositionDeleteFile::DeletionVector {
                path,
                range,
                cardinality,
            } => {
                deleted_positions |= crate::io::deletion_vector::read_deletion_vector(
                    store_ctx,
                    path,
                    range.clone(),
                    *cardinality,
                )
                .await?;
                continue;
            }
            PositionDeleteFile::File {
                path,
                size,
                file_format,
            } => {
                if *file_format != DataFileFormat::Parquet {
                    return datafusion_common::exec_err!(
                        "Unsupported Iceberg position delete file: {path}"
                    );
                }
                (path, *size)
            }
        };
        let (store, path) = store_ctx.resolve(file_path)?;
        let delete_batches =
            read_parquet_all(store.clone(), &path, file_size, metadata_size_hint).await?;
        for batch in delete_batches {
            let file_paths = batch
                .column_by_name(POS_DELETE_FILE_PATH_COL)
                .ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "position-delete file {} missing '{}' column",
                        file_path, POS_DELETE_FILE_PATH_COL
                    ))
                })?
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "position-delete file {} '{}' column is not Utf8",
                        file_path, POS_DELETE_FILE_PATH_COL
                    ))
                })?
                .clone();
            let positions = batch
                .column_by_name(POS_DELETE_POS_COL)
                .ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "position-delete file {} missing '{}' column",
                        file_path, POS_DELETE_POS_COL
                    ))
                })?
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "position-delete file {} '{}' column is not Int64",
                        file_path, POS_DELETE_POS_COL
                    ))
                })?
                .clone();
            for row_index in 0..file_paths.len() {
                if file_paths.is_null(row_index) || positions.is_null(row_index) {
                    continue;
                }
                if file_paths.value(row_index) != data_file_path {
                    // A delete file may reference multiple data files.
                    continue;
                }
                let position = positions.value(row_index);
                if position >= 0 {
                    deleted_positions.insert(position as u64);
                }
            }
        }
    }

    Ok(deleted_positions)
}

/// A fully-loaded equality-delete set for one delete file.
struct LoadedEqualityDelete {
    /// Ordered fields forming the equality key projection.
    key_fields: Vec<EqualityKeyField>,
    /// Converter used to encode rows into sortable byte representations; NULLs
    /// compare equal to NULLs (IS NOT DISTINCT FROM semantics).
    converter: RowConverter,
    /// Encoded rows from the equality-delete file.
    deleted_rows: HashSet<OwnedRow>,
    /// Estimated heap footprint in bytes accounted in `_reservation`.
    size_bytes: usize,
    /// Query memory-pool reservation released automatically when this delete set is dropped.
    _reservation: MemoryReservation,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct EqualityKeyField {
    pub(crate) field_id: i32,
    pub(crate) data_column_path: Vec<String>,
    pub(crate) data_type: DataType,
}

/// Resolve the current data-column name and Arrow type for each equality field id.
pub(crate) fn resolve_equality_key_fields(
    iceberg_schema: &IcebergSchema,
    equality_ids: &[i32],
) -> Result<Vec<EqualityKeyField>> {
    let mut key_fields = Vec::with_capacity(equality_ids.len());
    for field_id in equality_ids {
        let field = iceberg_schema.field_by_id(*field_id).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "equality delete references unknown field id {field_id}"
            ))
        })?;
        if !matches!(field.field_type.as_ref(), crate::spec::Type::Primitive(ty) if !matches!(ty, crate::spec::PrimitiveType::Float | crate::spec::PrimitiveType::Double | crate::spec::PrimitiveType::Variant | crate::spec::PrimitiveType::Unknown | crate::spec::PrimitiveType::Geometry { .. } | crate::spec::PrimitiveType::Geography { .. }))
        {
            return Err(DataFusionError::Plan(format!(
                "Unsupported equality-delete key type {} for field {field_id}",
                field.field_type
            )));
        }
        let arrow_type = crate::datasource::type_converter::iceberg_type_to_arrow(
            &field.field_type,
        )
        .map_err(|error| {
            DataFusionError::External(Box::new(std::io::Error::other(format!(
                "failed to translate equality field '{}' to Arrow: {error}",
                field.name
            ))))
        })?;
        key_fields.push(EqualityKeyField {
            field_id: *field_id,
            data_column_path: crate::equality_schema::equality_field_path(
                iceberg_schema.as_struct().fields(),
                *field_id,
            )
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Equality field {field_id} must be a primitive field outside lists and maps"
                ))
            })?
            .iter()
            .map(|field| field.name.clone())
            .collect(),
            data_type: arrow_type,
        });
    }
    Ok(key_fields)
}

const DEFAULT_EQUALITY_DELETE_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct EqualityDeleteCacheKey {
    table_url: String,
    path: String,
    size: u64,
    equality_ids: Vec<i32>,
    key_signature: Vec<(Vec<String>, DataType)>,
}

struct RetainedEqualityDelete {
    value: Arc<LoadedEqualityDelete>,
    bytes: usize,
    last_used: u64,
}

#[derive(Default)]
struct EqualityDeleteCacheState {
    retained: HashMap<EqualityDeleteCacheKey, RetainedEqualityDelete>,
    in_flight:
        HashMap<EqualityDeleteCacheKey, Weak<tokio::sync::OnceCell<Arc<LoadedEqualityDelete>>>>,
    retained_bytes: usize,
    clock: u64,
}

enum CacheLookup {
    Hit(Arc<LoadedEqualityDelete>),
    InFlight(Arc<tokio::sync::OnceCell<Arc<LoadedEqualityDelete>>>),
}

/// Bounded, concurrent, deduplicated per-scan cache of decoded [`LoadedEqualityDelete`] sets.
///
/// Retained entries are bounded by `max_bytes` (with LRU eviction) and every decoded delete set
/// reserves its memory in the query [`MemoryPool`] for the lifetime of its `Arc`. Concurrent
/// requests for the same delete file deduplicate via a weak `OnceCell` registry so the file is
/// fetched and hashed at most once while in-flight.
pub(crate) struct EqualityDeleteCache {
    max_bytes: usize,
    state: Mutex<EqualityDeleteCacheState>,
}

impl Default for EqualityDeleteCache {
    fn default() -> Self {
        Self::with_max_bytes(DEFAULT_EQUALITY_DELETE_CACHE_MAX_BYTES)
    }
}

impl EqualityDeleteCache {
    pub(crate) fn with_max_bytes(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            state: Mutex::new(EqualityDeleteCacheState::default()),
        }
    }

    fn lookup_or_register(&self, key: &EqualityDeleteCacheKey) -> Result<CacheLookup> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| DataFusionError::Internal("EqualityDeleteCache mutex poisoned".into()))?;
        guard.clock = guard.clock.wrapping_add(1);
        let tick = guard.clock;
        if let Some(entry) = guard.retained.get_mut(key) {
            entry.last_used = tick;
            return Ok(CacheLookup::Hit(Arc::clone(&entry.value)));
        }
        if let Some(cell) = guard.in_flight.get(key).and_then(Weak::upgrade) {
            return Ok(CacheLookup::InFlight(cell));
        }
        let cell = Arc::new(tokio::sync::OnceCell::new());
        guard.in_flight.insert(key.clone(), Arc::downgrade(&cell));
        Ok(CacheLookup::InFlight(cell))
    }

    fn insert_retained(
        &self,
        key: EqualityDeleteCacheKey,
        loaded: Arc<LoadedEqualityDelete>,
    ) -> Result<()> {
        let bytes = loaded.size_bytes;
        let mut evicted = Vec::new();
        {
            let mut guard = self.state.lock().map_err(|_| {
                DataFusionError::Internal("EqualityDeleteCache mutex poisoned".into())
            })?;
            guard.in_flight.retain(|_, weak| weak.strong_count() > 0);
            if bytes > self.max_bytes {
                return Ok(());
            }
            if let Some(existing) = guard.retained.remove(&key) {
                guard.retained_bytes = guard.retained_bytes.saturating_sub(existing.bytes);
                evicted.push(existing.value);
            }
            while guard.retained_bytes.saturating_add(bytes) > self.max_bytes {
                let Some(lru_key) = guard
                    .retained
                    .iter()
                    .min_by_key(|(_, entry)| entry.last_used)
                    .map(|(k, _)| k.clone())
                else {
                    break;
                };
                if let Some(removed) = guard.retained.remove(&lru_key) {
                    guard.retained_bytes = guard.retained_bytes.saturating_sub(removed.bytes);
                    evicted.push(removed.value);
                }
            }
            if guard.retained_bytes.saturating_add(bytes) <= self.max_bytes {
                guard.clock = guard.clock.wrapping_add(1);
                let tick = guard.clock;
                guard.retained.insert(
                    key,
                    RetainedEqualityDelete {
                        value: loaded,
                        bytes,
                        last_used: tick,
                    },
                );
                guard.retained_bytes = guard.retained_bytes.saturating_add(bytes);
            }
        }
        drop(evicted);
        Ok(())
    }

    fn evict_one_lru(&self) -> Result<bool> {
        let evicted = {
            let mut guard = self.state.lock().map_err(|_| {
                DataFusionError::Internal("EqualityDeleteCache mutex poisoned".into())
            })?;
            let Some(lru_key) = guard
                .retained
                .iter()
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(k, _)| k.clone())
            else {
                return Ok(false);
            };
            guard.retained.remove(&lru_key).map(|removed| {
                guard.retained_bytes = guard.retained_bytes.saturating_sub(removed.bytes);
                removed.value
            })
        };
        let had_entry = evicted.is_some();
        drop(evicted);
        Ok(had_entry)
    }

    #[cfg(test)]
    fn retained_stats(&self) -> (usize, usize) {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        (guard.retained.len(), guard.retained_bytes)
    }
}

impl fmt::Debug for EqualityDeleteCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EqualityDeleteCache")
            .field("max_bytes", &self.max_bytes)
            .finish_non_exhaustive()
    }
}

fn try_grow_with_eviction(
    reservation: &mut MemoryReservation,
    delta: usize,
    cache: &EqualityDeleteCache,
) -> Result<()> {
    if delta == 0 {
        return Ok(());
    }
    loop {
        match reservation.try_grow(delta) {
            Ok(()) => return Ok(()),
            Err(err) => {
                if !cache.evict_one_lru()? {
                    return Err(err);
                }
            }
        }
    }
}

fn estimate_equality_delete_bytes(
    deleted_rows: &HashSet<OwnedRow>,
    row_payload_bytes: usize,
    key_fields: &[EqualityKeyField],
) -> usize {
    let table_bytes = deleted_rows
        .capacity()
        .saturating_mul(std::mem::size_of::<OwnedRow>() + std::mem::size_of::<usize>());
    let key_meta_bytes = key_fields
        .iter()
        .map(|f| {
            std::mem::size_of::<EqualityKeyField>()
                + f.data_column_path.iter().map(String::len).sum::<usize>()
        })
        .sum::<usize>();
    table_bytes
        .saturating_add(row_payload_bytes)
        .saturating_add(key_meta_bytes)
        .max(std::mem::size_of::<LoadedEqualityDelete>())
}

async fn load_single_equality_delete(
    store_ctx: &StoreContext,
    delete_file: &EqualityDeleteFile,
    key_fields: Vec<EqualityKeyField>,
    metadata_size_hint: Option<usize>,
    memory_pool: &Arc<dyn MemoryPool>,
    cache: &EqualityDeleteCache,
) -> Result<LoadedEqualityDelete> {
    let sort_fields: Vec<SortField> = key_fields
        .iter()
        .map(|field| SortField::new(field.data_type.clone()))
        .collect();
    let converter = RowConverter::new(sort_fields)
        .map_err(|error| DataFusionError::ArrowError(Box::new(error), None))?;

    let (store, path) = store_ctx.resolve(&delete_file.path)?;
    let key_batches = read_equality_delete_keys(
        Arc::clone(store),
        &path,
        delete_file.size,
        &key_fields,
        &delete_file.path,
        metadata_size_hint,
    )
    .await?;
    let mut reservation = MemoryConsumer::new("IcebergEqualityDeleteSet").register(memory_pool);
    let mut deleted_rows = HashSet::new();
    let mut row_payload_bytes = 0usize;
    let mut reserved_bytes = 0usize;
    for key_columns in key_batches {
        let rows = converter
            .convert_columns(&key_columns)
            .map_err(|error| DataFusionError::ArrowError(Box::new(error), None))?;
        for row_index in 0..rows.num_rows() {
            let owned = rows.row(row_index).owned();
            let row_len = owned.as_ref().len();
            if deleted_rows.insert(owned) {
                row_payload_bytes = row_payload_bytes.saturating_add(row_len);
            }
        }
        let estimated =
            estimate_equality_delete_bytes(&deleted_rows, row_payload_bytes, &key_fields);
        if estimated > reserved_bytes {
            try_grow_with_eviction(&mut reservation, estimated - reserved_bytes, cache)?;
            reserved_bytes = estimated;
        }
    }
    let final_bytes = estimate_equality_delete_bytes(&deleted_rows, row_payload_bytes, &key_fields);
    if final_bytes > reserved_bytes {
        try_grow_with_eviction(&mut reservation, final_bytes - reserved_bytes, cache)?;
        reserved_bytes = final_bytes;
    }
    Ok(LoadedEqualityDelete {
        key_fields,
        converter,
        deleted_rows,
        size_bytes: reserved_bytes,
        _reservation: reservation,
    })
}

async fn load_equality_deletes_cached(
    table_url: &str,
    store_ctx: &StoreContext,
    delete_files: &[EqualityDeleteFile],
    iceberg_schema: &IcebergSchema,
    metadata_size_hint: Option<usize>,
    concurrency: usize,
    cache: &EqualityDeleteCache,
    memory_pool: &Arc<dyn MemoryPool>,
) -> Result<Vec<Arc<LoadedEqualityDelete>>> {
    if delete_files.is_empty() {
        return Ok(Vec::new());
    }

    let mut tasks = Vec::with_capacity(delete_files.len());
    for delete_file in delete_files {
        if delete_file.file_format != DataFileFormat::Parquet {
            return datafusion_common::exec_err!(
                "Unsupported Iceberg equality delete file: {}",
                delete_file.path
            );
        }
        if delete_file.equality_ids.is_empty() {
            return Err(DataFusionError::Plan(format!(
                "equality delete file {} has empty equality_ids",
                delete_file.path
            )));
        }
        let key_fields = resolve_equality_key_fields(iceberg_schema, &delete_file.equality_ids)?;
        let key_signature: Vec<(Vec<String>, DataType)> = key_fields
            .iter()
            .map(|f| (f.data_column_path.clone(), f.data_type.clone()))
            .collect();
        let cache_key = EqualityDeleteCacheKey {
            table_url: table_url.to_string(),
            path: delete_file.path.clone(),
            size: delete_file.size,
            equality_ids: delete_file.equality_ids.clone(),
            key_signature,
        };
        let lookup = cache.lookup_or_register(&cache_key)?;
        let df_cloned = delete_file.clone();
        let pool = Arc::clone(memory_pool);
        tasks.push(async move {
            match lookup {
                CacheLookup::Hit(loaded) => Ok(loaded),
                CacheLookup::InFlight(cell) => {
                    let loaded = cell
                        .get_or_try_init(|| async move {
                            load_single_equality_delete(
                                store_ctx,
                                &df_cloned,
                                key_fields,
                                metadata_size_hint,
                                &pool,
                                cache,
                            )
                            .await
                            .map(Arc::new)
                        })
                        .await?;
                    cache.insert_retained(cache_key, Arc::clone(loaded))?;
                    Ok::<Arc<LoadedEqualityDelete>, DataFusionError>(Arc::clone(loaded))
                }
            }
        });
    }

    stream::iter(tasks)
        .buffered(concurrency.max(1))
        .try_collect()
        .await
}

#[cfg(test)]
async fn load_equality_deletes(
    store_ctx: &StoreContext,
    delete_files: &[EqualityDeleteFile],
    iceberg_schema: &IcebergSchema,
    metadata_size_hint: Option<usize>,
) -> Result<Vec<LoadedEqualityDelete>> {
    let pool: Arc<dyn MemoryPool> =
        Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default());
    let cache = EqualityDeleteCache::default();
    let loaded = load_equality_deletes_cached(
        "test://table",
        store_ctx,
        delete_files,
        iceberg_schema,
        metadata_size_hint,
        4,
        &cache,
        &pool,
    )
    .await?;
    loaded
        .into_iter()
        .map(|arc| {
            let converter = RowConverter::new(
                arc.key_fields
                    .iter()
                    .map(|f| SortField::new(f.data_type.clone()))
                    .collect(),
            )
            .map_err(|error| DataFusionError::ArrowError(Box::new(error), None))?;
            Ok(LoadedEqualityDelete {
                key_fields: arc
                    .key_fields
                    .iter()
                    .map(|f| EqualityKeyField {
                        field_id: f.field_id,
                        data_column_path: f.data_column_path.clone(),
                        data_type: f.data_type.clone(),
                    })
                    .collect(),
                converter,
                deleted_rows: arc.deleted_rows.clone(),
                size_bytes: arc.size_bytes,
                _reservation: MemoryConsumer::new("test").register(&pool),
            })
        })
        .collect()
}

fn equality_key_column(
    batch: &RecordBatch,
    path: &[String],
    expected: &DataType,
) -> std::result::Result<ArrayRef, String> {
    let (root, children) = path.split_first().ok_or("Empty equality key path")?;
    let mut column = batch
        .column_by_name(root)
        .cloned()
        .ok_or_else(|| format!("missing equality column {root}"))?;
    for name in children {
        let parent = column
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| format!("Equality key parent is not a struct: {name}"))?;
        let child = parent
            .column_by_name(name)
            .ok_or_else(|| format!("missing equality key child {name}"))?;
        let nulls = NullBuffer::union(parent.nulls(), child.nulls());
        column = make_array(
            child
                .to_data()
                .into_builder()
                .nulls(nulls)
                .build()
                .map_err(|error| error.to_string())?,
        );
    }
    if column.data_type() == expected {
        return Ok(column);
    }
    let compatible = matches!(
        (column.data_type(), expected),
        (DataType::Int32, DataType::Int64)
            | (DataType::Utf8View | DataType::LargeUtf8, DataType::Utf8)
            | (
                DataType::Binary | DataType::BinaryView | DataType::LargeBinary,
                DataType::Binary | DataType::BinaryView | DataType::LargeBinary
            )
    ) || matches!((column.data_type(), expected), (DataType::Decimal128(p, s), DataType::Decimal128(q, t)) if p <= q && s == t);
    if !compatible {
        return Err(format!(
            "equality column {path:?} has type {}, expected {expected}",
            column.data_type()
        ));
    }
    datafusion::arrow::compute::cast(&column, expected).map_err(|error| error.to_string())
}

fn project_equality_key_columns(
    batch: &RecordBatch,
    key_fields: &[EqualityKeyField],
) -> std::result::Result<Vec<ArrayRef>, String> {
    key_fields
        .iter()
        .map(|field| equality_key_column(batch, &field.data_column_path, &field.data_type))
        .collect()
}

struct EqualityDeleteProjection {
    mask: ProjectionMask,
    key_column_paths: Vec<Vec<String>>,
}

impl EqualityDeleteProjection {
    fn try_new(
        parquet_schema: &SchemaDescriptor,
        key_fields: &[EqualityKeyField],
    ) -> std::result::Result<Self, String> {
        let mut leaf_indices = Vec::with_capacity(key_fields.len());
        let mut key_column_paths = Vec::with_capacity(key_fields.len());
        for key_field in key_fields {
            let mut matching = parquet_schema
                .columns()
                .iter()
                .enumerate()
                .filter(|(_, column)| {
                    let info = column.self_type().get_basic_info();
                    info.has_id() && info.id() == key_field.field_id
                });
            let (index, column) = matching.next().ok_or_else(|| {
                format!(
                    "missing column with Iceberg field id {}",
                    key_field.field_id
                )
            })?;
            if matching.next().is_some() {
                return Err(format!(
                    "multiple columns have Iceberg field id {}",
                    key_field.field_id
                ));
            }
            if column.max_rep_level() != 0 {
                return Err(format!(
                    "Equality key {} cannot be nested in a list or map",
                    key_field.field_id
                ));
            }
            leaf_indices.push(index);
            key_column_paths.push(column.path().parts().to_vec());
        }
        Ok(Self {
            mask: ProjectionMask::leaves(parquet_schema, leaf_indices),
            key_column_paths,
        })
    }

    fn project_key_columns(
        &self,
        batch: &RecordBatch,
        key_fields: &[EqualityKeyField],
    ) -> std::result::Result<Vec<ArrayRef>, String> {
        self.key_column_paths
            .iter()
            .zip(key_fields)
            .map(|(path, field)| equality_key_column(batch, path, &field.data_type))
            .collect()
    }
}

async fn read_equality_delete_keys(
    store: Arc<dyn object_store::ObjectStore>,
    path: &ObjectPath,
    size: u64,
    key_fields: &[EqualityKeyField],
    display_path: &str,
    metadata_size_hint: Option<usize>,
) -> Result<Vec<Vec<ArrayRef>>> {
    let reader = ObjectStoreParquetReader::new(store, path.clone(), size, metadata_size_hint);
    let builder = ParquetRecordBatchStreamBuilder::new(reader)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let projection = EqualityDeleteProjection::try_new(builder.parquet_schema(), key_fields)
        .map_err(|error| {
            DataFusionError::Internal(format!("equality delete file {display_path}: {error}"))
        })?;
    let mut stream = builder
        .with_projection(projection.mask.clone())
        .build()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let mut key_batches = Vec::new();
    while let Some(batch) = stream
        .try_next()
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?
    {
        key_batches.push(
            projection
                .project_key_columns(&batch, key_fields)
                .map_err(|error| {
                    DataFusionError::Internal(format!(
                        "equality delete file {display_path}: {error}"
                    ))
                })?,
        );
    }
    Ok(key_batches)
}

/// Read all RecordBatches from a Parquet file on the given store.
async fn read_parquet_all(
    store: Arc<dyn object_store::ObjectStore>,
    path: &ObjectPath,
    size: u64,
    metadata_size_hint: Option<usize>,
) -> Result<Vec<RecordBatch>> {
    let reader = ObjectStoreParquetReader::new(store, path.clone(), size, metadata_size_hint);
    let builder = ParquetRecordBatchStreamBuilder::new(reader)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let stream = builder
        .build()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let batches: Vec<RecordBatch> = stream
        .try_collect::<Vec<_>>()
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    Ok(batches)
}

/// Compute a boolean mask where `true` keeps the row, `false` drops it.
#[cfg(test)]
fn compute_delete_mask(
    batch: &RecordBatch,
    row_offset: u64,
    deleted_positions: &RoaringTreemap,
    equality_deletes: &[LoadedEqualityDelete],
) -> Result<datafusion::arrow::array::BooleanArray> {
    compute_delete_mask_with_positions(batch, None, row_offset, deleted_positions, equality_deletes)
}

fn compute_delete_mask_with_positions<T: std::borrow::Borrow<LoadedEqualityDelete>>(
    batch: &RecordBatch,
    position_col_idx: Option<usize>,
    row_offset: u64,
    deleted_positions: &RoaringTreemap,
    equality_deletes: &[T],
) -> Result<datafusion::arrow::array::BooleanArray> {
    let row_count = batch.num_rows();
    let mut keep_rows = vec![true; row_count];

    if !deleted_positions.is_empty() {
        if let Some(pos_idx) = position_col_idx {
            let positions = batch
                .column(pos_idx)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Parquet row number column is not Int64".into())
                })?;
            for (row_idx, keep) in keep_rows.iter_mut().enumerate() {
                let pos = positions.value(row_idx);
                if pos >= 0 && deleted_positions.contains(pos as u64) {
                    *keep = false;
                }
            }
        } else {
            let end_offset = row_offset + row_count as u64;
            let mut positions = deleted_positions.iter();
            positions.advance_to(row_offset);
            for position in positions.take_while(|position| *position < end_offset) {
                keep_rows[(position - row_offset) as usize] = false;
            }
        }
    }

    // Equality deletes: convert data-batch rows once per distinct key signature and probe each set.
    let mut converted_cache: Vec<(&[EqualityKeyField], Vec<OwnedRow>)> = Vec::new();
    for equality_delete in equality_deletes {
        let equality_delete = equality_delete.borrow();
        let cache_idx = if let Some(idx) = converted_cache
            .iter()
            .position(|(fields, _)| *fields == equality_delete.key_fields.as_slice())
        {
            idx
        } else {
            let key_columns = project_equality_key_columns(batch, &equality_delete.key_fields)
                .map_err(|error| {
                    DataFusionError::Internal(format!("equality-delete apply: {error}"))
                })?;
            let rows = equality_delete
                .converter
                .convert_columns(&key_columns)
                .map_err(|error| DataFusionError::ArrowError(Box::new(error), None))?;
            let owned = (0..row_count)
                .map(|row_index| rows.row(row_index).owned())
                .collect::<Vec<OwnedRow>>();
            let idx = converted_cache.len();
            converted_cache.push((equality_delete.key_fields.as_slice(), owned));
            idx
        };
        let key_rows = &converted_cache[cache_idx].1;
        for (row_index, keep_row) in keep_rows.iter_mut().enumerate() {
            if !*keep_row {
                continue;
            }
            if equality_delete.deleted_rows.contains(&key_rows[row_index]) {
                *keep_row = false;
            }
        }
    }

    Ok(datafusion::arrow::array::BooleanArray::from(keep_rows))
}

fn plan_contains_merge_metadata(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    let mut found = false;
    plan.apply(|node| {
        if node.is::<IcebergMergeMetadataExec>() {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}

pub(crate) fn is_infallible_pruning_expr(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let expr_ref = expr.as_ref();
    if expr_ref.is::<Column>() || expr_ref.is::<Literal>() {
        return true;
    }
    if let Some(bin) = expr_ref.downcast_ref::<BinaryExpr>() {
        let safe_op = matches!(
            bin.op(),
            Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq
                | Operator::IsDistinctFrom
                | Operator::IsNotDistinctFrom
                | Operator::And
                | Operator::Or
        );
        return safe_op
            && is_infallible_pruning_expr(bin.left())
            && is_infallible_pruning_expr(bin.right());
    }
    if let Some(not_expr) = expr_ref.downcast_ref::<NotExpr>() {
        return is_infallible_pruning_expr(not_expr.arg());
    }
    if let Some(is_null) = expr_ref.downcast_ref::<IsNullExpr>() {
        return is_infallible_pruning_expr(is_null.arg());
    }
    if let Some(is_not_null) = expr_ref.downcast_ref::<IsNotNullExpr>() {
        return is_infallible_pruning_expr(is_not_null.arg());
    }
    if let Some(in_list) = expr_ref.downcast_ref::<InListExpr>() {
        return is_infallible_pruning_expr(in_list.expr())
            && in_list.list().iter().all(is_infallible_pruning_expr);
    }
    if let Some(dyn_expr) = expr_ref.downcast_ref::<DynamicFilterPhysicalExpr>() {
        return dyn_expr
            .children()
            .into_iter()
            .all(is_infallible_pruning_expr)
            && dyn_expr
                .current()
                .map(|curr| is_infallible_pruning_expr(&curr))
                .unwrap_or(false);
    }
    if format!("{expr:?}").starts_with("HashTableLookupExpr") {
        return expr.children().into_iter().all(is_infallible_pruning_expr);
    }
    false
}

pub(crate) fn map_and_validate_delete_apply_filter(
    filter: &Arc<dyn PhysicalExpr>,
    input_file_projection: Option<&ProjectionExprs>,
    input_schema: &SchemaRef,
    iceberg_schema: &IcebergSchema,
    has_row_deletes: bool,
) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    let is_volatile = filter.exists(|e| Ok(e.is_volatile_node())).unwrap_or(true);
    if is_volatile || expression_references_input_file_metadata(filter) {
        return Ok(None);
    }

    let mapped = if let Some(proj) = input_file_projection {
        let mut invalid = false;
        let rewritten = Arc::clone(filter)
            .transform_up(|node| {
                if let Some(col) = node.downcast_ref::<Column>() {
                    let Some(pe) = proj.as_ref().get(col.index()) else {
                        invalid = true;
                        return Ok(Transformed::no(node));
                    };
                    if expression_references_input_file_metadata(&pe.expr) {
                        invalid = true;
                        return Ok(Transformed::no(node));
                    }
                    return Ok(Transformed::yes(Arc::clone(&pe.expr)));
                }
                Ok(Transformed::no(node))
            })?
            .data;
        if invalid || expression_references_input_file_metadata(&rewritten) {
            return Ok(None);
        }
        rewritten
    } else {
        Arc::clone(filter)
    };

    if has_row_deletes && !is_infallible_pruning_expr(&mapped) {
        return Ok(None);
    }

    let mut valid_columns = true;
    mapped.apply(|node| {
        if let Some(col) = node.downcast_ref::<Column>() {
            if col.index() >= input_schema.fields().len() {
                valid_columns = false;
                return Ok(TreeNodeRecursion::Stop);
            }
            let arrow_field = input_schema.field(col.index());
            if arrow_field.name().starts_with("__sail_iceberg_equality_")
                || col.name().starts_with("__sail_iceberg_equality_")
            {
                valid_columns = false;
                return Ok(TreeNodeRecursion::Stop);
            }
            let Some(ice_field) = iceberg_schema.field_by_name(arrow_field.name()) else {
                valid_columns = false;
                return Ok(TreeNodeRecursion::Stop);
            };
            if let Ok(Some(fid)) = iceberg_field_id(arrow_field)
                && fid != ice_field.id
            {
                valid_columns = false;
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    if !valid_columns {
        return Ok(None);
    }
    Ok(Some(mapped))
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used)]
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use datafusion::arrow::row::{RowConverter, SortField};
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::physical_plan::FileScanConfigBuilder;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_plan::collect;
    use datafusion::physical_plan::limit::GlobalLimitExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion_common::Statistics;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
    use parquet::file::properties::WriterProperties;
    use parquet::schema::parser::parse_message_type;

    use super::*;
    use crate::io::test_store::TestStore;
    use crate::spec::{NestedField, PrimitiveType, Type};

    #[tokio::test]
    async fn unsupported_delete_formats_are_rejected_before_file_io() -> Result<()> {
        let store_ctx = StoreContext::new(
            Arc::new(InMemory::new()),
            &Url::parse("memory://iceberg/table/").unwrap(),
        )?;
        let schema = IcebergSchema::builder().build().unwrap();
        for file_format in [DataFileFormat::Avro, DataFileFormat::Orc] {
            let path = "memory://iceberg/table/missing".to_string();
            let positions = [PositionDeleteFile::File {
                path: path.clone(),
                size: 123,
                file_format,
            }];
            let error = load_deleted_positions(&store_ctx, &positions, "data.parquet", None)
                .await
                .unwrap_err();
            assert!(
                matches!(error, DataFusionError::Execution(message) if message == format!("Unsupported Iceberg position delete file: {path}"))
            );
            let equality = [EqualityDeleteFile {
                path: path.clone(),
                size: 123,
                file_format,
                equality_ids: vec![1],
            }];
            let error = load_equality_deletes(&store_ctx, &equality, &schema, None)
                .await
                .err()
                .unwrap();
            assert!(
                matches!(error, DataFusionError::Execution(message) if message == format!("Unsupported Iceberg equality delete file: {path}"))
            );
        }
        Ok(())
    }

    #[test]
    fn row_selection_preserves_positions_and_bounds_fragmentation() {
        let positions = RoaringTreemap::from_iter([0, 1, 5, 6, 9]);
        assert_eq!(
            live_row_selection(&positions, 12),
            Some(RowSelection::from(vec![
                RowSelector::skip(2),
                RowSelector::select(3),
                RowSelector::skip(2),
                RowSelector::select(2),
                RowSelector::skip(1),
                RowSelector::select(2),
            ]))
        );
        assert!(live_row_selection(&positions, 9).is_none());
        assert_eq!(
            live_row_selection(&RoaringTreemap::from_iter(0..12), 12),
            Some(RowSelection::from(vec![RowSelector::skip(12)]))
        );
        let fragmented = RoaringTreemap::from_iter((0..20_000).step_by(2));
        assert!(live_row_selection(&fragmented, 20_000).is_none());
    }

    #[tokio::test]
    async fn delete_files_use_the_session_metadata_size_hint() -> Result<()> {
        let pos_delete_schema = Arc::new(ArrowSchema::new(vec![
            Field::new(POS_DELETE_FILE_PATH_COL, DataType::Utf8, false),
            Field::new(POS_DELETE_POS_COL, DataType::Int64, false),
        ]));
        let data_file_path = "memory://iceberg/table/data.parquet";
        let pos_deletes = RecordBatch::try_new(
            pos_delete_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![data_file_path; 2])),
                Arc::new(Int64Array::from(vec![1, 3])),
            ],
        )?;
        let mut pos_writer = ArrowWriter::try_new(Vec::new(), pos_delete_schema, None)?;
        pos_writer.write(&pos_deletes)?;
        let pos_bytes = pos_writer.into_inner()?;
        let pos_size = pos_bytes.len() as u64;

        let eq_delete_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false)
                .with_metadata([(PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string())]),
        ]));
        let eq_deletes = RecordBatch::try_new(
            eq_delete_schema.clone(),
            vec![Arc::new(Int64Array::from(vec![0, 4]))],
        )?;
        let mut eq_writer = ArrowWriter::try_new(Vec::new(), eq_delete_schema, None)?;
        eq_writer.write(&eq_deletes)?;
        let eq_bytes = eq_writer.into_inner()?;
        let eq_size = eq_bytes.len() as u64;

        let table_url = Url::parse("memory://iceberg/table/").unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from_iter_values(0..5))],
        )?;
        let iceberg_schema = IcebergSchema::builder()
            .with_fields([Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .unwrap();

        // Both position-delete and equality-delete Parquet files must honor the session hint:
        // a hint covering the whole file reads it in one request, while a smaller hint reads
        // the footer first.
        for (bytes, size, positional, equality, expected_ids) in [
            (
                &pos_bytes,
                pos_size,
                vec![PositionDeleteFile::File {
                    path: "memory://iceberg/table/deletes.parquet".to_string(),
                    size: pos_size,
                    file_format: DataFileFormat::Parquet,
                }],
                vec![],
                vec![0, 2, 4],
            ),
            (
                &eq_bytes,
                eq_size,
                vec![],
                vec![EqualityDeleteFile {
                    path: "memory://iceberg/table/deletes.parquet".to_string(),
                    size: eq_size,
                    file_format: DataFileFormat::Parquet,
                    equality_ids: vec![1],
                }],
                vec![1, 2, 3],
            ),
        ] {
            for hint in [size as usize, 16] {
                let store = Arc::new(TestStore::new(Arc::new(InMemory::new())));
                store
                    .put(
                        &ObjectPath::from("table/deletes.parquet"),
                        bytes.clone().into(),
                    )
                    .await?;
                let mut config = SessionConfig::new();
                config.options_mut().execution.parquet.metadata_size_hint = Some(hint);
                let ctx = SessionContext::new_with_config(config);
                ctx.register_object_store(&table_url, store.clone());

                let input =
                    MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], schema.clone(), None)?;
                let apply = Arc::new(IcebergDeleteApplyExec::new(
                    input,
                    data_file_path.to_string(),
                    positional.clone(),
                    equality.clone(),
                    table_url.to_string(),
                    iceberg_schema.clone(),
                ));
                let batches = collect(apply, ctx.task_ctx()).await?;
                let ids = batches
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                            .values()
                            .iter()
                            .copied()
                    })
                    .collect::<Vec<_>>();
                assert_eq!(ids, expected_ids);
                let largest_read = store.largest_read.load(Ordering::Relaxed);
                if hint == size as usize {
                    assert_eq!(largest_read, hint);
                } else {
                    assert!(largest_read < size as usize, "largest read {largest_read}");
                }
            }
        }
        Ok(())
    }

    async fn scan_vector(
        positions: RoaringTreemap,
        known_rows: bool,
        projection: Vec<usize>,
        limit: Option<usize>,
        merge_metadata: bool,
        sort_rows: bool,
    ) -> Result<(Vec<RecordBatch>, MetricsSet)> {
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_batch_size(17));
        let store = Arc::new(InMemory::new());
        let table_url = Url::parse("memory://iceberg/table/").unwrap();
        ctx.register_object_store(&table_url, store.clone());
        let store_ctx = StoreContext::new(store.clone(), &table_url)?;
        let data_file_path = "memory://iceberg/table/data.parquet";
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from_iter_values((0..1024).map(
                |position| if sort_rows { 1023 - position } else { position },
            )))],
        )?;
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(128))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), schema.clone(), Some(properties))?;
        writer.write(&batch)?;
        let bytes = writer.into_inner()?;
        let size = bytes.len() as u64;
        store
            .put(&ObjectPath::from("table/data.parquet"), bytes.into())
            .await?;
        let schema = if merge_metadata {
            Arc::new(crate::row_lineage::append_lineage_fields(&schema)?)
        } else {
            schema
        };
        let table_schema =
            datafusion::datasource::table_schema::TableSchema::builder(schema.clone());
        let table_schema = if merge_metadata {
            table_schema.with_virtual_columns(vec![
                crate::row_level_metadata::parquet_row_position_field(&schema),
            ])
        } else {
            table_schema
        };
        let vectors = crate::io::deletion_vector::write_deletion_vectors(
            &store_ctx,
            &table_url,
            vec![crate::io::deletion_vector::DeletionVector {
                referenced_data_file: data_file_path.to_string(),
                partition_spec_id: 0,
                partition: vec![],
                positions,
            }],
            crate::io::deletion_vector::TARGET_PUFFIN_SIZE,
        )
        .await?;
        let mut file = PartitionedFile::new("table/data.parquet", size);
        if known_rows {
            let mut stats = Statistics::new_unknown(&schema);
            stats.num_rows = Precision::Exact(1024);
            file.statistics = Some(Arc::new(stats));
        }
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::parse("memory://iceberg")?,
            Arc::new(ParquetSource::new(table_schema.build())),
        )
        .with_file_groups(vec![FileGroup::from(vec![file])])
        .with_projection_indices(Some(projection))?
        .with_preserve_order(true)
        .build();
        let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
        // Identity/default projections must not prevent selection at the leaf scan.
        let expressions: Vec<(Arc<dyn PhysicalExpr>, String)> = scan
            .schema()
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                (
                    Arc::new(datafusion::physical_expr::expressions::Column::new(
                        field.name(),
                        index,
                    )) as _,
                    if field.name() == "id" {
                        "selected_id".to_string()
                    } else {
                        field.name().clone()
                    },
                )
            })
            .collect();
        let scan: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(expressions, scan)?);
        let scan = if merge_metadata {
            Arc::new(IcebergMergeMetadataExec::try_new(
                scan,
                data_file_path.to_string(),
                0,
                "{}".to_string(),
                Some("file".to_string()),
                Some("position".to_string()),
                Some(crate::row_lineage::RowLineage {
                    first_row_id: Some(10_000),
                    data_sequence_number: 7,
                }),
            )?) as Arc<dyn ExecutionPlan>
        } else {
            scan
        };
        let apply = Arc::new(IcebergDeleteApplyExec::new(
            scan,
            data_file_path.to_string(),
            vectors
                .iter()
                .map(PositionDeleteFile::try_from)
                .collect::<Result<_>>()?,
            vec![],
            table_url.to_string(),
            IcebergSchema::builder().build().unwrap(),
        ));
        let plan: Arc<dyn ExecutionPlan> = match limit {
            Some(limit) => Arc::new(GlobalLimitExec::new(apply.clone(), 0, Some(limit))),
            None => apply.clone(),
        };
        let plan = if sort_rows {
            let ordering = datafusion::physical_expr::LexOrdering::new(vec![
                datafusion::physical_expr::PhysicalSortExpr::new_default(Arc::new(
                    datafusion::physical_expr::expressions::Column::new("selected_id", 0),
                )),
            ])
            .unwrap();
            datafusion::physical_planner::DefaultPhysicalPlanner::default().optimize_physical_plan(
                Arc::new(SortExec::new(ordering, plan)),
                &ctx.state(),
                |_, _| {},
            )?
        } else {
            plan
        };
        let plan = sail_telemetry::trace_execution_plan(plan, Default::default())?;
        let batches = collect(plan, ctx.task_ctx()).await?;
        Ok((batches, apply.metrics().unwrap()))
    }

    #[tokio::test]
    async fn parquet_selection_preserves_traced_projections_across_row_groups() -> Result<()> {
        let positions = RoaringTreemap::from_iter((0..128).chain([511, 512, 513, 600, 1023]));
        for known_rows in [true, false] {
            let (batches, metrics) =
                scan_vector(positions.clone(), known_rows, vec![0], None, false, false).await?;
            let actual = batches
                .iter()
                .flat_map(|batch| {
                    assert_eq!(batch.schema().field(0).name(), "selected_id");
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied()
                })
                .collect::<Vec<_>>();
            assert_eq!(
                actual,
                (0..1024)
                    .filter(|id| !positions.contains(*id as u64))
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                metrics
                    .sum_by_name("position_delete_row_selections")
                    .unwrap()
                    .as_usize(),
                usize::from(known_rows)
            );
            assert_eq!(
                metrics
                    .sum_by_name("position_delete_fallbacks")
                    .unwrap()
                    .as_usize(),
                usize::from(!known_rows)
            );
            let (batches, _) =
                scan_vector(positions.clone(), known_rows, vec![], Some(3), false, false).await?;
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
            assert!(batches.iter().all(|batch| batch.num_columns() == 0));
        }
        let (batches, metrics) = scan_vector(
            RoaringTreemap::from_iter(0..1024),
            true,
            vec![0],
            None,
            false,
            false,
        )
        .await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
        assert_eq!(
            metrics
                .sum_by_name("position_delete_row_selections")
                .unwrap()
                .as_usize(),
            1
        );
        Ok(())
    }

    #[tokio::test]
    async fn parquet_selection_retains_merge_positions_and_lineage() -> Result<()> {
        let positions = RoaringTreemap::from_iter((128..256).chain([1, 511, 512, 513, 600, 1023]));
        let expected = (0..1024i64)
            .filter(|id| !positions.contains(*id as u64))
            .collect::<Vec<_>>();
        for known_rows in [true, false] {
            let (batches, metrics) = scan_vector(
                positions.clone(),
                known_rows,
                vec![0, 1, 2, 3],
                None,
                true,
                false,
            )
            .await?;
            for (name, values) in [
                ("selected_id", expected.clone()),
                ("position", expected.clone()),
                (
                    crate::row_lineage::ROW_ID_COLUMN,
                    expected.iter().map(|position| 10_000 + position).collect(),
                ),
                (
                    crate::row_lineage::LAST_UPDATED_SEQUENCE_COLUMN,
                    vec![7; expected.len()],
                ),
            ] {
                let actual = batches
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column_by_name(name)
                            .unwrap()
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                            .values()
                            .iter()
                            .copied()
                    })
                    .collect::<Vec<_>>();
                assert_eq!(actual, values, "{name}");
            }
            assert_eq!(
                metrics
                    .sum_by_name("position_delete_row_selections")
                    .unwrap()
                    .as_usize(),
                usize::from(known_rows)
            );
            assert_eq!(
                metrics
                    .sum_by_name("position_delete_fallbacks")
                    .unwrap()
                    .as_usize(),
                usize::from(!known_rows)
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn sorting_retains_physical_delete_positions() -> Result<()> {
        let positions = RoaringTreemap::from_iter((128..256).chain([1, 511, 512, 600]));
        let expected = (0..1024)
            .filter(|id| !positions.contains((1023 - id) as u64))
            .collect::<Vec<_>>();
        for known_rows in [true, false] {
            let (batches, metrics) =
                scan_vector(positions.clone(), known_rows, vec![0], None, false, true).await?;
            let actual = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied()
                })
                .collect::<Vec<_>>();
            assert_eq!(actual, expected);
            assert_eq!(
                metrics
                    .sum_by_name("position_delete_row_selections")
                    .unwrap()
                    .as_usize(),
                usize::from(known_rows)
            );
            assert_eq!(
                metrics
                    .sum_by_name("position_delete_fallbacks")
                    .unwrap()
                    .as_usize(),
                usize::from(!known_rows)
            );
        }
        Ok(())
    }

    fn make_batch() -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![0, 1, 2, 3, 4])),
                Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn equality_projection_reads_only_key_fields_and_restores_key_order() {
        let parquet_schema = SchemaDescriptor::new(Arc::new(
            parse_message_type(
                "message test {
                    REQUIRED INT64 extra = 9;
                    REQUIRED BINARY second (UTF8) = 2;
                    REQUIRED INT64 first = 1;
                }",
            )
            .unwrap(),
        ));
        let key_fields = vec![
            EqualityKeyField {
                field_id: 1,
                data_column_path: vec!["first".to_string()],
                data_type: DataType::Int64,
            },
            EqualityKeyField {
                field_id: 2,
                data_column_path: vec!["second".to_string()],
                data_type: DataType::Utf8,
            },
        ];

        let projection = EqualityDeleteProjection::try_new(&parquet_schema, &key_fields).unwrap();

        assert_eq!(
            projection.mask,
            ProjectionMask::roots(&parquet_schema, [1, 2])
        );
        assert_eq!(
            projection.key_column_paths,
            vec![vec!["first"], vec!["second"]]
        );
    }

    #[test]
    fn equality_projection_rejects_duplicate_field_ids() {
        let parquet_schema = SchemaDescriptor::new(Arc::new(
            parse_message_type(
                "message test {
                    REQUIRED INT64 first = 1;
                    REQUIRED INT64 duplicate = 1;
                }",
            )
            .unwrap(),
        ));
        let key_fields = vec![EqualityKeyField {
            field_id: 1,
            data_column_path: vec!["first".to_string()],
            data_type: DataType::Int64,
        }];

        let error = EqualityDeleteProjection::try_new(&parquet_schema, &key_fields)
            .err()
            .unwrap();

        assert!(error.contains("multiple columns have Iceberg field id 1"));
    }

    #[test]
    fn mask_drops_positions_within_range() {
        let batch = make_batch();
        let positions = RoaringTreemap::from_iter([1, 3, 100]);
        let mask = compute_delete_mask(&batch, 0, &positions, &[]).unwrap();
        // Rows 1 and 3 dropped.
        let values = (0..mask.len())
            .map(|index| mask.value(index))
            .collect::<Vec<_>>();
        assert_eq!(values, vec![true, false, true, false, true]);
    }

    #[test]
    fn mask_respects_row_offset_window() {
        let batch = make_batch(); // 5 rows
        // Upstream row offset 10 means this batch spans rows [10, 15).
        let positions = RoaringTreemap::from_iter([9, 11, 14, 20]);
        let mask = compute_delete_mask(&batch, 10, &positions, &[]).unwrap();
        // Positions 11 and 14 drop rows 1 and 4; the other positions are outside the batch.
        let values = (0..mask.len())
            .map(|index| mask.value(index))
            .collect::<Vec<_>>();
        assert_eq!(values, vec![true, false, true, true, false]);
    }

    #[test]
    fn mask_applies_equality_deletes() {
        let batch = make_batch();
        let key_fields = vec![EqualityKeyField {
            field_id: 1,
            data_column_path: vec!["id".to_string()],
            data_type: DataType::Int64,
        }];
        let converter = RowConverter::new(vec![SortField::new(DataType::Int64)]).unwrap();
        let delete_rows = converter
            .convert_columns(&[Arc::new(Int64Array::from(vec![2i64, 4])) as _])
            .unwrap();
        let mut deleted_rows = HashSet::new();
        for row_index in 0..delete_rows.num_rows() {
            deleted_rows.insert(delete_rows.row(row_index).owned());
        }
        let pool: Arc<dyn MemoryPool> =
            Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default());
        let equality_deletes = vec![LoadedEqualityDelete {
            key_fields,
            converter,
            deleted_rows,
            size_bytes: 0,
            _reservation: MemoryConsumer::new("test").register(&pool),
        }];

        let mask =
            compute_delete_mask(&batch, 0, &RoaringTreemap::new(), &equality_deletes).unwrap();
        let values = (0..mask.len())
            .map(|index| mask.value(index))
            .collect::<Vec<_>>();
        // id 0,1,2,3,4 → keep 0,1,3; drop 2 and 4.
        assert_eq!(values, vec![true, true, false, true, false]);
    }

    #[test]
    fn mask_combines_positions_and_equality() {
        let batch = make_batch();
        let positions = RoaringTreemap::from_iter([0]); // drops row 0

        let key_fields = vec![EqualityKeyField {
            field_id: 1,
            data_column_path: vec!["id".to_string()],
            data_type: DataType::Int64,
        }];
        let converter = RowConverter::new(vec![SortField::new(DataType::Int64)]).unwrap();
        let delete_rows = converter
            .convert_columns(&[Arc::new(Int64Array::from(vec![4i64])) as _])
            .unwrap();
        let mut deleted_rows = HashSet::new();
        deleted_rows.insert(delete_rows.row(0).owned());
        let pool: Arc<dyn MemoryPool> =
            Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default());
        let equality_deletes = vec![LoadedEqualityDelete {
            key_fields,
            converter,
            deleted_rows,
            size_bytes: 0,
            _reservation: MemoryConsumer::new("test").register(&pool),
        }];

        let mask = compute_delete_mask(&batch, 0, &positions, &equality_deletes).unwrap();
        let values = (0..mask.len())
            .map(|index| mask.value(index))
            .collect::<Vec<_>>();
        assert_eq!(values, vec![false, true, true, true, false]);
    }

    #[test]
    fn mask_noop_when_no_deletes() {
        let batch = make_batch();
        let mask = compute_delete_mask(&batch, 0, &RoaringTreemap::new(), &[]).unwrap();
        assert!((0..mask.len()).all(|i| mask.value(i)));
    }

    #[tokio::test]
    async fn equality_delete_cache_bounds_memory_and_deduplicates_concurrent_loads() {
        use datafusion::execution::memory_pool::GreedyMemoryPool;

        let store = Arc::new(object_store::memory::InMemory::new());
        let table_url = Url::parse("memory:///eq_cache_test/").unwrap();
        let store_ctx = StoreContext::new(store.clone(), &table_url).unwrap();
        let ice_schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields([Arc::new(crate::spec::types::NestedField::required(
                1,
                "id",
                crate::spec::types::Type::Primitive(crate::spec::types::PrimitiveType::Long),
            ))])
            .build()
            .unwrap();
        let eq_schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new("id", DataType::Int64, false).with_metadata(
                HashMap::from([(
                    parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
                    "1".to_string(),
                )]),
            ),
        ]));

        let mut delete_files = Vec::new();
        for idx in 0..2i64 {
            let ids: Vec<i64> = (idx * 100..(idx + 1) * 100).collect();
            let batch = RecordBatch::try_new(
                Arc::clone(&eq_schema),
                vec![Arc::new(Int64Array::from(ids))],
            )
            .unwrap();
            let mut buf = Vec::new();
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(&mut buf, Arc::clone(&eq_schema), None)
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let size = buf.len() as u64;
            let rel = format!("data/eq-{idx}.parquet");
            store_ctx
                .prefixed
                .put(&ObjectPath::from(rel.as_str()), buf.into())
                .await
                .unwrap();
            delete_files.push(EqualityDeleteFile {
                path: rel,
                size,
                file_format: DataFileFormat::Parquet,
                equality_ids: vec![1],
            });
        }

        // 1. Concurrent deduplication + memory reservation accounting.
        let unbounded: Arc<dyn MemoryPool> =
            Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default());
        let cache = EqualityDeleteCache::default();
        let (a, b) = tokio::try_join!(
            load_equality_deletes_cached(
                table_url.as_str(),
                &store_ctx,
                &delete_files[0..1],
                &ice_schema,
                None,
                2,
                &cache,
                &unbounded,
            ),
            load_equality_deletes_cached(
                table_url.as_str(),
                &store_ctx,
                &delete_files[0..1],
                &ice_schema,
                None,
                2,
                &cache,
                &unbounded,
            ),
        )
        .unwrap();
        assert!(Arc::ptr_eq(&a[0], &b[0]));
        let one_set_bytes = a[0].size_bytes;
        assert!(one_set_bytes > 0);
        drop(a);
        drop(b);

        // 2. Bounded cache + GreedyMemoryPool pressure evicts idle LRU entries so the second
        //    delete file fits within a pool sized for ~1.5 delete sets, and releases all memory
        //    once the cache is dropped.
        let tight_pool: Arc<dyn MemoryPool> =
            Arc::new(GreedyMemoryPool::new(one_set_bytes + one_set_bytes / 2));
        let bounded_cache = EqualityDeleteCache::with_max_bytes(one_set_bytes);
        let first = load_equality_deletes_cached(
            table_url.as_str(),
            &store_ctx,
            &delete_files[0..1],
            &ice_schema,
            None,
            1,
            &bounded_cache,
            &tight_pool,
        )
        .await
        .unwrap();
        assert_eq!(bounded_cache.retained_stats(), (1, one_set_bytes));
        assert_eq!(tight_pool.reserved(), one_set_bytes);
        drop(first);

        let second = load_equality_deletes_cached(
            table_url.as_str(),
            &store_ctx,
            &delete_files[1..2],
            &ice_schema,
            None,
            1,
            &bounded_cache,
            &tight_pool,
        )
        .await
        .unwrap();
        assert_eq!(bounded_cache.retained_stats().0, 1);
        assert!(bounded_cache.retained_stats().1 <= one_set_bytes);
        drop(second);
        drop(bounded_cache);
        assert_eq!(tight_pool.reserved(), 0);
    }
}
