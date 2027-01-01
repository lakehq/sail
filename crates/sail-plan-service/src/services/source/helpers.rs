// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::Schema;
use async_trait::async_trait;
use datafusion::datasource::source_as_provider;
use datafusion::execution::SessionState;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_common::{Constraint, Constraints, DataFusionError, Statistics};
use datafusion_expr::{Expr, TableProviderFilterPushDown, TableSource};
use sail_common_datafusion::catalog::CatalogTableConstraint;
use sail_common_datafusion::datasource::{DataSource, DataSourceRegistry};
use sail_common_datafusion::streaming::source::{StreamSource, StreamSourceTableProvider};
use sail_data_source::listing::ListingPhysicalPlanner;
use sail_physical_plan::streaming::source_unwrap::StreamSourceUnwrapExec;
use sail_plan_analyzer::analysis::ExternalSourceDescription;
use sail_plan_backend::arrow::schema_from_arrow;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::{
    PinnedScanProvider, PinnedSource, TableProviderScanAdapter,
    extract_primary_key_from_constraints,
};
use sail_plan_core::graph::{SourceCapabilities, SymbolTable};
use sail_plan_engine::runtime::{DecodedSourceOption, SnapshotLookupSelector};

use crate::error::PlanServiceResult;

const HIDDEN_METADATA_FIELD_KEY: &str = "__sail_hidden_metadata";

pub(in crate::services::source) struct DataSourceScanAdapter {
    data_source: Arc<dyn DataSource>,
    table_source: Arc<dyn TableSource>,
    listing_planner: Arc<ListingPhysicalPlanner>,
    cached_statistics: Option<Statistics>,
    cached_partition_count: Option<usize>,
}

impl DataSourceScanAdapter {
    pub(in crate::services::source) async fn into_pinned_provider(
        state: &SessionState,
        data_source: Arc<dyn DataSource>,
        table_source: Arc<dyn TableSource>,
        listing_planner: Arc<ListingPhysicalPlanner>,
    ) -> Arc<dyn PinnedScanProvider> {
        if let Ok(provider) = source_as_provider(&table_source) {
            if let Some(stream_provider) = provider.downcast_ref::<StreamSourceTableProvider>() {
                return Arc::new(StreamSourceScanAdapter {
                    source: Arc::clone(stream_provider.source()),
                });
            }
            Arc::new(TableProviderScanAdapter::with_session_metadata(provider, state).await)
        } else {
            let mut cached_statistics = None;
            let mut cached_partition_count = None;
            // Lake sources (Delta, Iceberg) perform log or manifest I/O inside
            // create_physical_scan. Do not invoke it eagerly with empty filters during source
            // resolution.
            if Arc::clone(&data_source).as_lake_source().is_none() {
                let exec = match listing_planner
                    .plan_scan(state, &table_source, None, &[], None, None)
                    .await
                {
                    Ok(Some(plan)) => Ok(plan),
                    Ok(None) => {
                        data_source
                            .create_physical_scan(state, Arc::clone(&table_source), None, &[], None)
                            .await
                    }
                    Err(err) => Err(err),
                };
                if let Ok(exec) = exec {
                    let stats_ctx = match state.statistics_registry() {
                        Some(reg) => StatisticsContext::new_with_registry(reg.clone()),
                        None => StatisticsContext::new(),
                    };
                    cached_statistics = stats_ctx
                        .compute(exec.as_ref(), &StatisticsArgs::new())
                        .ok()
                        .map(|s| (*s).clone());
                    cached_partition_count =
                        Some(exec.output_partitioning().partition_count().max(1));
                }
            }
            Arc::new(Self {
                data_source,
                table_source,
                listing_planner,
                cached_statistics,
                cached_partition_count,
            })
        }
    }
}

#[async_trait]
impl PinnedScanProvider for DataSourceScanAdapter {
    fn schema(&self) -> Arc<Schema> {
        self.table_source.schema()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> PlanBackendResult<Vec<TableProviderFilterPushDown>> {
        Ok(self.table_source.supports_filters_pushdown(filters)?)
    }

    fn statistics(&self) -> Option<Statistics> {
        self.cached_statistics.clone().or_else(|| {
            source_as_provider(&self.table_source)
                .ok()
                .and_then(|provider| provider.statistics())
        })
    }

    fn known_partition_count(&self) -> Option<usize> {
        self.cached_partition_count
    }

    fn is_file_scan(&self) -> bool {
        let is_stream = source_as_provider(&self.table_source)
            .ok()
            .is_some_and(|provider| {
                provider
                    .downcast_ref::<StreamSourceTableProvider>()
                    .is_some()
            });
        !is_stream
    }

    fn primary_key(&self) -> Vec<u32> {
        let from_source = extract_primary_key_from_constraints(self.table_source.constraints());
        if !from_source.is_empty() {
            return from_source;
        }
        source_as_provider(&self.table_source)
            .ok()
            .map(|provider| extract_primary_key_from_constraints(provider.constraints()))
            .unwrap_or_default()
    }

    fn metadata_scan_source(&self) -> Option<(Arc<dyn DataSource>, Arc<dyn TableSource>)> {
        Some((
            Arc::clone(&self.data_source),
            Arc::clone(&self.table_source),
        ))
    }

    fn listing_table_sources(&self) -> Vec<Arc<dyn TableSource>> {
        vec![Arc::clone(&self.table_source)]
    }

    async fn scan(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        self.scan_with_limit(state, projection, filters, None).await
    }

    async fn scan_with_limit(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        self.scan_with_options(state, projection, filters, limit, false)
            .await
    }

    async fn scan_with_options(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
        require_input_file_metadata: bool,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        if let Ok(provider) = source_as_provider(&self.table_source)
            && let Some(stream_provider) = provider.downcast_ref::<StreamSourceTableProvider>()
        {
            let proj_vec = projection.map(|p| p.to_vec());
            let raw = stream_provider
                .source()
                .scan(state, proj_vec.as_ref(), filters, limit)
                .await?;
            return Ok(Arc::new(StreamSourceUnwrapExec::try_new(raw)?));
        }
        let effective_source = if require_input_file_metadata {
            self.data_source
                .with_input_file_metadata_required(Arc::clone(&self.table_source))
        } else {
            Arc::clone(&self.table_source)
        };
        if let Some(plan) = self
            .listing_planner
            .plan_scan(state, &effective_source, projection, filters, limit, None)
            .await?
        {
            return Ok(plan);
        }
        let plan = self
            .data_source
            .create_physical_scan(state, effective_source, projection, filters, limit)
            .await?;
        Ok(plan)
    }
}

pub(in crate::services::source) fn resolve_catalog_table_constraints(
    constraints: &[CatalogTableConstraint],
    schema: &Schema,
) -> Constraints {
    let fields = schema.fields();
    let lookup = |col: &str| -> Option<usize> {
        let mut positions = fields
            .iter()
            .enumerate()
            .filter(|(_, f)| f.name().eq_ignore_ascii_case(col));
        let (first, _) = positions.next()?;
        if positions.next().is_some() {
            return None;
        }
        Some(first)
    };
    let mut resolved = Vec::new();
    for constraint in constraints {
        match constraint {
            CatalogTableConstraint::Unique { columns, .. } => {
                if let Some(indices) = columns
                    .iter()
                    .map(|c| lookup(c))
                    .collect::<Option<Vec<_>>>()
                {
                    resolved.push(Constraint::Unique(indices));
                }
            }
            CatalogTableConstraint::PrimaryKey { columns, .. } => {
                if let Some(indices) = columns
                    .iter()
                    .map(|c| lookup(c))
                    .collect::<Option<Vec<_>>>()
                {
                    resolved.push(Constraint::PrimaryKey(indices));
                }
            }
        }
    }
    Constraints::new_unverified(resolved)
}

pub(in crate::services::source) struct RegisteredTableScanAdapter {
    pub table_source: Arc<dyn TableSource>,
    pub listing_planner: Arc<ListingPhysicalPlanner>,
}

#[async_trait]
impl PinnedScanProvider for RegisteredTableScanAdapter {
    fn schema(&self) -> Arc<Schema> {
        self.table_source.schema()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> PlanBackendResult<Vec<TableProviderFilterPushDown>> {
        Ok(self.table_source.supports_filters_pushdown(filters)?)
    }

    fn is_file_scan(&self) -> bool {
        true
    }

    fn primary_key(&self) -> Vec<u32> {
        let from_source = extract_primary_key_from_constraints(self.table_source.constraints());
        if !from_source.is_empty() {
            return from_source;
        }
        source_as_provider(&self.table_source)
            .ok()
            .map(|provider| extract_primary_key_from_constraints(provider.constraints()))
            .unwrap_or_default()
    }

    fn listing_table_sources(&self) -> Vec<Arc<dyn TableSource>> {
        vec![Arc::clone(&self.table_source)]
    }

    async fn scan(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        self.scan_with_limit(state, projection, filters, None).await
    }

    async fn scan_with_limit(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let Some(plan) = self
            .listing_planner
            .plan_scan(state, &self.table_source, projection, filters, limit, None)
            .await?
        else {
            return Err(PlanBackendError::DataFusion(DataFusionError::Internal(
                "failed to plan registered partition table scan".to_string(),
            )));
        };
        Ok(plan)
    }
}

pub(in crate::services::source) struct MultiDataSourceScanAdapter {
    pub schema: Arc<Schema>,
    pub adapters: Vec<Arc<dyn PinnedScanProvider>>,
}

#[async_trait]
impl PinnedScanProvider for MultiDataSourceScanAdapter {
    fn schema(&self) -> Arc<Schema> {
        Arc::clone(&self.schema)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> PlanBackendResult<Vec<TableProviderFilterPushDown>> {
        let mut combined = vec![TableProviderFilterPushDown::Exact; filters.len()];
        for adapter in &self.adapters {
            let support = adapter.supports_filters_pushdown(filters)?;
            for (acc, s) in combined.iter_mut().zip(support) {
                *acc = match (acc.clone(), s) {
                    (TableProviderFilterPushDown::Unsupported, _)
                    | (_, TableProviderFilterPushDown::Unsupported) => {
                        TableProviderFilterPushDown::Unsupported
                    }
                    (TableProviderFilterPushDown::Inexact, _)
                    | (_, TableProviderFilterPushDown::Inexact) => {
                        TableProviderFilterPushDown::Inexact
                    }
                    (TableProviderFilterPushDown::Exact, TableProviderFilterPushDown::Exact) => {
                        TableProviderFilterPushDown::Exact
                    }
                };
            }
        }
        Ok(combined)
    }

    fn known_partition_count(&self) -> Option<usize> {
        let mut total = 0usize;
        for adapter in &self.adapters {
            total = total.saturating_add(adapter.known_partition_count()?);
        }
        Some(total.max(1))
    }

    fn is_file_scan(&self) -> bool {
        true
    }

    fn listing_table_sources(&self) -> Vec<Arc<dyn TableSource>> {
        self.adapters
            .iter()
            .flat_map(|adapter| adapter.listing_table_sources())
            .collect()
    }

    async fn scan(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        self.scan_with_limit(state, projection, filters, None).await
    }

    async fn scan_with_limit(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let mut plans = Vec::with_capacity(self.adapters.len());
        for adapter in &self.adapters {
            plans.push(
                adapter
                    .scan_with_limit(state, projection, filters, limit)
                    .await?,
            );
        }
        Ok(UnionExec::try_new(plans)?)
    }
}

struct StreamSourceScanAdapter {
    source: Arc<dyn StreamSource>,
}

#[async_trait]
impl PinnedScanProvider for StreamSourceScanAdapter {
    fn schema(&self) -> Arc<Schema> {
        self.source.data_schema()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> PlanBackendResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![
            TableProviderFilterPushDown::Unsupported;
            filters.len()
        ])
    }

    async fn scan(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let proj_vec = projection.map(|p| p.to_vec());
        let raw = self
            .source
            .scan(state, proj_vec.as_ref(), filters, None)
            .await?;
        Ok(Arc::new(StreamSourceUnwrapExec::try_new(raw)?))
    }
}

pub(in crate::services::source) fn option_pairs(
    options: &[DecodedSourceOption],
) -> Vec<(String, String)> {
    options
        .iter()
        .map(|option| (option.key.clone(), option.value.clone()))
        .collect()
}

pub(in crate::services::source) fn format_temporal_selector_tag(
    options: &[(String, String)],
) -> String {
    if options.is_empty() {
        return String::new();
    }
    let mut out = String::from("|temporal:");
    for (i, (k, v)) in options.iter().enumerate() {
        if i > 0 {
            out.push('&');
        }
        out.push_str(k);
        out.push('=');
        out.push_str(v);
    }
    out
}

pub(in crate::services::source) fn ordered_read_options_tag(
    options: &[(String, String)],
) -> String {
    if options.is_empty() {
        return String::new();
    }
    let mut out = String::from("|ordered_options:");
    for (i, (k, v)) in options.iter().enumerate() {
        if i > 0 {
            out.push('&');
        }
        out.push_str(k);
        out.push('=');
        out.push_str(v);
    }
    out
}

pub(in crate::services::source) fn canonical_read_options_tag(
    format: &str,
    options: &[(String, String)],
) -> Option<String> {
    if options.is_empty() {
        return Some(String::new());
    }
    let mut normalized: BTreeMap<String, String> = BTreeMap::new();
    for (k, v) in options {
        let mut key = k.to_ascii_lowercase();
        if format.eq_ignore_ascii_case("csv") && key == "delimiter" {
            key = "sep".to_string();
        }
        if let Some(prev) = normalized.insert(key, v.clone())
            && prev != *v
        {
            return None;
        }
    }
    let mut out = String::from("|options:");
    for (i, (k, v)) in normalized.iter().enumerate() {
        if i > 0 {
            out.push('&');
        }
        out.push_str(k);
        out.push('=');
        out.push_str(v);
    }
    Some(out)
}

pub(in crate::services::source) fn selector_tag(selector: &SnapshotLookupSelector) -> String {
    match selector {
        SnapshotLookupSelector::Latest => "latest".to_string(),
        SnapshotLookupSelector::Version(version) => format!("version:{version}"),
        SnapshotLookupSelector::TimestampMicroseconds(timestamp) => {
            format!("timestamp:{timestamp}")
        }
        SnapshotLookupSelector::BranchOrTag(reference) => format!("ref:{reference}"),
        SnapshotLookupSelector::VersionExpression { expression, .. }
        | SnapshotLookupSelector::VersionGraph { expression, .. } => {
            format!("version_expr:{}", expression.0)
        }
        SnapshotLookupSelector::TimestampExpression { expression, .. }
        | SnapshotLookupSelector::TimestampGraph { expression, .. } => {
            format!("timestamp_expr:{}", expression.0)
        }
    }
}

pub(in crate::services::source) fn metadata_selector_tag(
    metadata_references: &[Vec<String>],
) -> String {
    if metadata_references.is_empty() {
        String::new()
    } else {
        format!(":meta={}", metadata_references.len())
    }
}

pub(in crate::services::source) type HiddenMetadataColumns = Vec<(String, bool)>;

pub(in crate::services::source) fn apply_hidden_metadata_columns(
    data_source_registry: &DataSourceRegistry,
    table_source: Arc<dyn TableSource>,
    metadata_references: &[Vec<String>],
    case_sensitive: bool,
) -> PlanServiceResult<(Arc<dyn TableSource>, HiddenMetadataColumns)> {
    if metadata_references.is_empty() {
        return Ok((table_source, Vec::new()));
    }
    let base_schema = table_source.schema();
    let matches = |a: &str, b: &str| {
        if case_sensitive {
            a == b
        } else {
            a.eq_ignore_ascii_case(b)
        }
    };
    let requested = |name: &str, child: Option<&str>| {
        if base_schema.fields().iter().any(|f| matches(f.name(), name)) {
            return false;
        }
        metadata_references.iter().any(|parts| {
            for split in 0..parts.len() {
                let root = &parts[split];
                if !matches(name, root) {
                    continue;
                }
                let inner = &parts[(split + 1)..];
                if inner.is_empty()
                    || child.is_some_and(|child_name| matches(inner[0].as_str(), child_name))
                {
                    return true;
                }
            }
            false
        })
    };
    for (_, lake) in data_source_registry.lake_sources()? {
        if let Some(scan) = lake.with_metadata_columns(table_source.as_ref(), &requested)? {
            let metadata_schema = scan.source.schema();
            let through_projection = scan.through_projection;
            let hidden = metadata_schema
                .fields()
                .iter()
                .filter(|f| {
                    !base_schema
                        .fields()
                        .iter()
                        .any(|bf| matches(bf.name(), f.name()))
                })
                .map(|f| (f.name().clone(), through_projection))
                .collect::<Vec<_>>();
            return Ok((scan.source, hidden));
        }
    }
    Ok((table_source, Vec::new()))
}

pub(in crate::services::source) fn build_external_description(
    pinned: &PinnedSource,
) -> PlanServiceResult<ExternalSourceDescription> {
    build_external_description_with_hidden(pinned, &[])
}

pub(in crate::services::source) fn build_external_description_with_hidden(
    pinned: &PinnedSource,
    hidden_columns: &[(String, bool)],
) -> PlanServiceResult<ExternalSourceDescription> {
    let mut symbols = SymbolTable::new();
    let mut data_types = Vec::new();
    let key_format = symbols
        .intern(&pinned.binding_key.format)
        .map_err(PlanBackendError::from)?;
    let key_identifier = symbols
        .intern(&pinned.binding_key.identifier)
        .map_err(PlanBackendError::from)?;
    let snapshot_version = pinned
        .snapshot_version
        .as_deref()
        .map(|version| symbols.intern(version).map_err(PlanBackendError::from))
        .transpose()?;
    let arrow_schema = if hidden_columns.is_empty() {
        Arc::clone(&pinned.arrow_schema)
    } else {
        let fields = pinned
            .arrow_schema
            .fields()
            .iter()
            .map(|f| {
                if let Some((_, through_projection)) =
                    hidden_columns.iter().find(|(h, _)| h == f.name())
                {
                    let mut meta = f.metadata().clone();
                    let tag = if *through_projection {
                        "project"
                    } else {
                        "scan"
                    };
                    meta.insert(HIDDEN_METADATA_FIELD_KEY.to_string(), tag.to_string());
                    Arc::new(f.as_ref().clone().with_metadata(meta))
                } else {
                    Arc::clone(f)
                }
            })
            .collect::<Vec<_>>();
        Arc::new(Schema::new_with_metadata(
            fields,
            pinned.arrow_schema.metadata().clone(),
        ))
    };
    let schema = schema_from_arrow(&mut symbols, &mut data_types, arrow_schema.as_ref())?;
    let primary_key = pinned.provider.primary_key();
    Ok(ExternalSourceDescription {
        symbols,
        data_types,
        key_format,
        key_identifier,
        schema,
        capabilities: SourceCapabilities::batch_default(),
        primary_key,
        snapshot_version,
        snapshot_row_count_exact: None,
    })
}
