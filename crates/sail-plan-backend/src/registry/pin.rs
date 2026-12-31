// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use arrow_schema::Schema;
use async_trait::async_trait;
use datafusion::datasource::TableProvider;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion_expr::{Expr, LogicalPlan, TableProviderFilterPushDown};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::Column;
use sail_plan_core::graph::{PlanGraph, SnapshotId, SourceId};

use crate::arrow::require_symbol;
use crate::error::{PlanBackendError, PlanBackendResult};

/// Backend scan interface abstracting over both DataFusion `TableProvider` and Sail `TableSource`
/// implementations (such as listing file sources).
#[async_trait]
pub trait PinnedScanProvider: Send + Sync {
    fn schema(&self) -> Arc<Schema>;

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> PlanBackendResult<Vec<TableProviderFilterPushDown>>;

    fn statistics(&self) -> Option<datafusion_common::Statistics> {
        None
    }

    fn is_file_scan(&self) -> bool {
        false
    }

    fn primary_key(&self) -> Vec<u32> {
        Vec::new()
    }

    fn metadata_scan_source(
        &self,
    ) -> Option<(
        Arc<dyn sail_common_datafusion::datasource::DataSource>,
        Arc<dyn datafusion_expr::TableSource>,
    )> {
        None
    }

    fn listing_table_sources(&self) -> Vec<Arc<dyn datafusion_expr::TableSource>> {
        Vec::new()
    }

    /// Returns the exact partition count of this scan when statically guaranteed (for example,
    /// an in-memory `MemTable`), or `None` when the runtime partition count is unknown or may
    /// exceed 1 (for example, file or lakehouse tables).
    fn known_partition_count(&self) -> Option<usize> {
        None
    }

    async fn scan(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>>;

    async fn scan_with_limit(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        self.scan(state, projection, filters).await
    }

    async fn scan_with_options(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
        _require_input_file_metadata: bool,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        self.scan_with_limit(state, projection, filters, limit)
            .await
    }
}

/// Pinned execution plan builder for opaque relation extensions (`RelationKind::Extension`) and
/// command sites.
#[async_trait]
pub trait PinnedPlanBuilder: Send + Sync {
    /// Returns `true` when the built plan holds a driver-local resource or non-serializable handle
    /// that requires execution on the driver rather than dispatch to workers.
    fn requires_driver_handle(&self) -> bool {
        false
    }

    async fn build(
        &self,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>>;
}

fn unwrap_table_provider(mut provider: &Arc<dyn TableProvider>) -> &Arc<dyn TableProvider> {
    while let Some(renamed) = provider
        .downcast_ref::<sail_common_datafusion::rename::table_provider::RenameTableProvider>(
    ) {
        provider = renamed.inner();
    }
    provider
}

/// Adapts any DataFusion `TableProvider` into a `PinnedScanProvider`.
pub struct TableProviderScanAdapter {
    provider: Arc<dyn TableProvider>,
    cached_statistics: Option<datafusion_common::Statistics>,
    cached_partition_count: Option<usize>,
}

impl TableProviderScanAdapter {
    pub fn new(provider: Arc<dyn TableProvider>) -> Self {
        Self {
            provider,
            cached_statistics: None,
            cached_partition_count: None,
        }
    }

    /// Probes lightweight file-listing statistics and output partition count for `ListingTable`
    /// providers (including those wrapped in `RenameTableProvider`) whose synchronous
    /// `TableProvider::statistics()` returns `None`.
    pub async fn with_session_metadata(
        provider: Arc<dyn TableProvider>,
        state: &SessionState,
    ) -> Self {
        use datafusion::physical_plan::ExecutionPlanProperties;
        use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};

        let mut cached_statistics = provider.statistics();
        let mut cached_partition_count = None;
        let inner = unwrap_table_provider(&provider);
        if inner
            .downcast_ref::<datafusion::datasource::listing::ListingTable>()
            .is_some()
            && let Ok(exec) = provider.scan(state, None, &[], None).await
        {
            if cached_statistics.is_none() {
                let stats_ctx = match state.statistics_registry() {
                    Some(reg) => StatisticsContext::new_with_registry(reg.clone()),
                    None => StatisticsContext::new(),
                };
                cached_statistics = stats_ctx
                    .compute(exec.as_ref(), &StatisticsArgs::new())
                    .ok()
                    .map(|s| (*s).clone());
            }
            cached_partition_count = Some(exec.output_partitioning().partition_count().max(1));
        }
        Self {
            provider,
            cached_statistics,
            cached_partition_count,
        }
    }
}

/// Extracts 0-based column indices from the first `Constraint::PrimaryKey` declared on a
/// `TableProvider` or `TableSource`.
pub fn extract_primary_key_from_constraints(
    constraints: Option<&datafusion_common::Constraints>,
) -> Vec<u32> {
    let Some(constraints) = constraints else {
        return Vec::new();
    };
    for constraint in constraints.iter() {
        if let datafusion_common::Constraint::PrimaryKey(indices) = constraint {
            return indices
                .iter()
                .filter_map(|&idx| u32::try_from(idx).ok())
                .collect();
        }
    }
    Vec::new()
}

#[async_trait]
impl PinnedScanProvider for TableProviderScanAdapter {
    fn schema(&self) -> Arc<Schema> {
        self.provider.schema()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> PlanBackendResult<Vec<TableProviderFilterPushDown>> {
        Ok(self.provider.supports_filters_pushdown(filters)?)
    }

    fn statistics(&self) -> Option<datafusion_common::Statistics> {
        self.cached_statistics
            .clone()
            .or_else(|| self.provider.statistics())
    }

    fn is_file_scan(&self) -> bool {
        unwrap_table_provider(&self.provider)
            .downcast_ref::<datafusion::datasource::listing::ListingTable>()
            .is_some()
    }

    fn primary_key(&self) -> Vec<u32> {
        extract_primary_key_from_constraints(self.provider.constraints())
    }

    fn known_partition_count(&self) -> Option<usize> {
        if let Some(count) = self.cached_partition_count {
            return Some(count);
        }
        let inner = unwrap_table_provider(&self.provider);
        if let Some(mem) = inner.downcast_ref::<datafusion::datasource::MemTable>() {
            return Some(mem.batches.len().max(1));
        }
        if inner
            .downcast_ref::<datafusion::datasource::empty::EmptyTable>()
            .is_some()
        {
            return Some(1);
        }
        None
    }

    async fn scan(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        Ok(self.provider.scan(state, projection, filters, None).await?)
    }

    async fn scan_with_limit(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        Ok(self
            .provider
            .scan(state, projection, filters, limit)
            .await?)
    }
}

/// Adapts a DataFusion `LogicalPlan` (such as a procedure-created temporary view) into a
/// `PinnedScanProvider`.
pub struct LogicalPlanScanAdapter {
    plan: Arc<LogicalPlan>,
}

impl LogicalPlanScanAdapter {
    pub fn new(plan: Arc<LogicalPlan>) -> Self {
        Self { plan }
    }
}

#[async_trait]
impl PinnedScanProvider for LogicalPlanScanAdapter {
    fn schema(&self) -> Arc<Schema> {
        Arc::clone(self.plan.schema().inner())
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
        _filters: &[Expr],
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let no_opt_state = crate::finalize::without_datafusion_optimizers(state);
        let raw = no_opt_state
            .create_physical_plan(self.plan.as_ref())
            .await?;
        let exec = crate::finalize::finalize_provider_execution_plan(
            raw,
            state.config_options().as_ref(),
        )?;
        let Some(indices) = projection else {
            return Ok(exec);
        };
        let schema = exec.schema();
        let exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = indices
            .iter()
            .map(|&idx| {
                let field = schema.field(idx);
                (
                    Arc::new(Column::new(field.name(), idx)) as Arc<dyn PhysicalExpr>,
                    field.name().clone(),
                )
            })
            .collect();
        Ok(Arc::new(ProjectionExec::try_new(exprs, exec)?))
    }
}

/// Portable binding key connecting a `PlanGraph` source and optional snapshot to a pinned provider.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ResourceBindingKey {
    pub format: String,
    pub identifier: String,
    pub snapshot_version: Option<String>,
}

/// Key guaranteeing concurrent scans of the same live table observe the same snapshot version.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SnapshotAcquisitionKey {
    pub format: String,
    pub identifier: String,
    pub selector: String,
}

/// Live pinned source provider retained for planning and execution.
#[derive(Clone)]
pub struct PinnedSource {
    pub binding_key: ResourceBindingKey,
    pub provider: Arc<dyn PinnedScanProvider>,
    pub arrow_schema: Arc<Schema>,
    pub snapshot_version: Option<String>,
}

/// Operation-scoped pin table ensuring repeated lookups for the same acquisition key reuse the same
/// pinned provider and snapshot version across planning attempts.
#[derive(Default)]
pub struct LakeSnapshotPins {
    pins: RwLock<HashMap<SnapshotAcquisitionKey, PinnedSource>>,
}

impl Clone for LakeSnapshotPins {
    fn clone(&self) -> Self {
        let map = self
            .pins
            .read()
            .map(|guard| guard.clone())
            .unwrap_or_default();
        Self {
            pins: RwLock::new(map),
        }
    }
}

impl LakeSnapshotPins {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, key: &SnapshotAcquisitionKey) -> Option<PinnedSource> {
        self.pins
            .read()
            .ok()
            .and_then(|guard| guard.get(key).cloned())
    }

    pub fn get_or_insert(&self, key: SnapshotAcquisitionKey, source: PinnedSource) -> PinnedSource {
        match self.pins.write() {
            Ok(mut guard) => guard.entry(key).or_insert(source).clone(),
            Err(_) => source,
        }
    }
}

/// Constructs the portable `ResourceBindingKey` for a resolved source and optional snapshot.
pub fn build_binding_key(
    graph: &PlanGraph,
    source_id: SourceId,
    snapshot_id: Option<SnapshotId>,
) -> PlanBackendResult<ResourceBindingKey> {
    let source = graph
        .resources()
        .source(source_id)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid source id {}", source_id.0)))?;
    let format = require_symbol(graph.symbols(), source.key.format)?;
    let identifier = require_symbol(graph.symbols(), source.key.identifier)?;
    let snapshot_version = match snapshot_id {
        Some(snapshot_id) => {
            let snapshot = graph
                .resources()
                .snapshot(source_id, snapshot_id)
                .ok_or_else(|| {
                    PlanBackendError::Admission(format!(
                        "invalid snapshot id {} for source {}",
                        snapshot_id.0, source_id.0
                    ))
                })?;
            Some(require_symbol(graph.symbols(), snapshot.key.version)?)
        }
        None => None,
    };
    Ok(ResourceBindingKey {
        format,
        identifier,
        snapshot_version,
    })
}
