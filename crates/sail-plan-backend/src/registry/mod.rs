// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use arrow_schema::{Field as ArrowField, Schema as ArrowSchema};
use async_trait::async_trait;
use datafusion::datasource::TableProvider;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_expr::{Expr as DfExpr, TableProviderFilterPushDown};
use datafusion_physical_expr::PhysicalExpr;
use sail_plan_core::graph::resources::FunctionDefinition;

use crate::error::{PlanBackendError, PlanBackendResult};

/// Backend scan interface abstracting over both DataFusion `TableProvider` and Sail `TableSource`
/// implementations (such as listing file sources).
#[async_trait]
pub trait PinnedScanProvider: Send + Sync {
    fn schema(&self) -> Arc<ArrowSchema>;

    fn supports_filters_pushdown(
        &self,
        filters: &[&DfExpr],
    ) -> PlanBackendResult<Vec<TableProviderFilterPushDown>>;

    async fn scan(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[DfExpr],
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
    fn schema(&self) -> Arc<ArrowSchema> {
        self.provider.schema()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&DfExpr],
    ) -> PlanBackendResult<Vec<TableProviderFilterPushDown>> {
        Ok(self.provider.supports_filters_pushdown(filters)?)
    }

    async fn scan(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[DfExpr],
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        Ok(self.provider.scan(state, projection, filters, None).await?)
    }
}

/// Portable binding key connecting a `PlanGraph` source + optional snapshot to a pinned provider.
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
    pub arrow_schema: Arc<ArrowSchema>,
    pub snapshot_version: Option<String>,
}

/// Operation-scoped pin table ensuring repeated lookups for the same acquisition key reuse the same
/// pinned provider and snapshot version across planning attempts.
#[derive(Default)]
pub struct LakeSnapshotPins {
    pins: RwLock<HashMap<SnapshotAcquisitionKey, PinnedSource>>,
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

/// Per-operation registry holding pinned table providers, snapshot pins, and speculative scopes.
pub struct ResourceRegistry {
    pins: LakeSnapshotPins,
    bindings: HashMap<ResourceBindingKey, PinnedSource>,
    scopes: HashMap<u32, HashSet<ResourceBindingKey>>,
}

impl ResourceRegistry {
    pub fn new() -> Self {
        Self {
            pins: LakeSnapshotPins::new(),
            bindings: HashMap::new(),
            scopes: HashMap::new(),
        }
    }

    pub fn pins(&self) -> &LakeSnapshotPins {
        &self.pins
    }

    /// Registers a pinned source under `scope_id`.
    pub fn register_source(&mut self, scope_id: u32, source: PinnedSource) {
        let key = source.binding_key.clone();
        self.bindings.insert(key.clone(), source);
        self.scopes.entry(scope_id).or_default().insert(key);
    }

    /// Looks up a previously pinned source by portable key.
    pub fn get_source(&self, key: &ResourceBindingKey) -> Option<&PinnedSource> {
        self.bindings.get(key)
    }

    /// Retires a speculative resource scope, releasing bindings no longer referenced by any active scope.
    pub fn retire_scope(&mut self, scope_id: u32) {
        let Some(removed) = self.scopes.remove(&scope_id) else {
            return;
        };
        for key in removed {
            let still_used = self.scopes.values().any(|keys| keys.contains(&key));
            if !still_used {
                self.bindings.remove(&key);
            }
        }
    }

    /// Sweeps all provisional scopes and transfers only `reachable_keys` into an immutable `ExecutionLease`.
    pub fn into_execution_lease(
        mut self,
        reachable_keys: &HashSet<ResourceBindingKey>,
    ) -> PlanBackendResult<ExecutionLease> {
        let mut leased = HashMap::with_capacity(reachable_keys.len());
        for key in reachable_keys {
            let pinned = self.bindings.remove(key).ok_or_else(|| {
                PlanBackendError::MissingBinding(format!(
                    "source {}:{} (snapshot {:?}) is not bound in resource registry",
                    key.format, key.identifier, key.snapshot_version
                ))
            })?;
            leased.insert(key.clone(), pinned);
        }
        self.bindings.clear();
        self.scopes.clear();
        Ok(ExecutionLease { bindings: leased })
    }
}

impl Default for ResourceRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// Immutable lease retaining only the pinned provider bindings reachable by an admitted plan.
pub struct ExecutionLease {
    bindings: HashMap<ResourceBindingKey, PinnedSource>,
}

impl ExecutionLease {
    pub fn empty() -> Self {
        Self {
            bindings: HashMap::new(),
        }
    }

    pub fn get_source(&self, key: &ResourceBindingKey) -> Option<&PinnedSource> {
        self.bindings.get(key)
    }

    pub fn len(&self) -> usize {
        self.bindings.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bindings.is_empty()
    }
}

/// Inputs passed to a scalar function kernel factory during execution plan assembly.
pub struct ScalarFunctionKernelContext {
    pub input_schema: Arc<ArrowSchema>,
    pub argument_expressions: Vec<Arc<dyn PhysicalExpr>>,
    pub argument_fields: Vec<Arc<ArrowField>>,
    pub return_field: Arc<ArrowField>,
}

/// Executable physical scalar function kernel created from a versioned primitive.
pub struct ScalarFunctionKernel {
    pub expression: Arc<dyn PhysicalExpr>,
}

/// Backend kernel lookup interface implemented by `FunctionPrimitiveRegistry` in `sail-plan-function`.
pub trait FunctionKernels: Send + Sync {
    fn supports_primitive(&self, name: &str, version: u32) -> bool;

    fn create_scalar_kernel(
        &self,
        primitive_name: &str,
        primitive_version: u32,
        definition: &FunctionDefinition,
        context: &ScalarFunctionKernelContext,
    ) -> PlanBackendResult<ScalarFunctionKernel>;
}
