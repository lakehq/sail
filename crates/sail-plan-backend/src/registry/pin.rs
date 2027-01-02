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

    async fn scan(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>>;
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

/// Adapts any DataFusion `TableProvider` into a `PinnedScanProvider`.
pub struct TableProviderScanAdapter {
    provider: Arc<dyn TableProvider>,
}

impl TableProviderScanAdapter {
    pub fn new(provider: Arc<dyn TableProvider>) -> Self {
        Self { provider }
    }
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

    async fn scan(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        Ok(self.provider.scan(state, projection, filters, None).await?)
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
        let exec = state.create_physical_plan(self.plan.as_ref()).await?;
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
