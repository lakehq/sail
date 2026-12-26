// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use datafusion::datasource::TableProvider;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::prelude::SessionContext;
use datafusion_common::ScalarValue;
use datafusion_expr::{LogicalPlan, TableProviderFilterPushDown, WindowFrame};
use datafusion_physical_expr::aggregate::AggregateFunctionExpr;
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_expr::window::WindowExpr;
use datafusion_physical_expr::{PhysicalExpr, PhysicalSortExpr};
use sail_plan_core::graph::{
    ExpressionProperties, FunctionDefinition, FunctionKind, FunctionOptions,
};

use crate::error::{PlanBackendError, PlanBackendResult};

/// Backend scan interface abstracting over both DataFusion `TableProvider` and Sail `TableSource`
/// implementations (such as listing file sources).
#[async_trait]
pub trait PinnedScanProvider: Send + Sync {
    fn schema(&self) -> Arc<arrow_schema::Schema>;

    fn supports_filters_pushdown(
        &self,
        filters: &[&datafusion_expr::Expr],
    ) -> PlanBackendResult<Vec<TableProviderFilterPushDown>>;

    async fn scan(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[datafusion_expr::Expr],
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>>;
}

/// Pinned execution plan builder for opaque extensions (`RelationKind::Extension`) and command
/// actions (`CommandKind::Action`).
#[async_trait]
pub trait PinnedPlanBuilder: Send + Sync {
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
    fn schema(&self) -> Arc<arrow_schema::Schema> {
        self.provider.schema()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&datafusion_expr::Expr],
    ) -> PlanBackendResult<Vec<TableProviderFilterPushDown>> {
        Ok(self.provider.supports_filters_pushdown(filters)?)
    }

    async fn scan(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[datafusion_expr::Expr],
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
    fn schema(&self) -> Arc<arrow_schema::Schema> {
        Arc::clone(self.plan.schema().inner())
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&datafusion_expr::Expr],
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
        _filters: &[datafusion_expr::Expr],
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
    pub arrow_schema: Arc<arrow_schema::Schema>,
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

/// Per-operation registry holding pinned table providers, local relations, site builders,
/// snapshot pins, and speculative scopes.
pub struct ResourceRegistry {
    pins: LakeSnapshotPins,
    bindings: HashMap<ResourceBindingKey, PinnedSource>,
    local_relations: HashMap<String, Arc<dyn ExecutionPlan>>,
    site_builders: HashMap<u32, Arc<dyn PinnedPlanBuilder>>,
    scopes: HashMap<u32, HashSet<ResourceBindingKey>>,
}

impl ResourceRegistry {
    pub fn new() -> Self {
        Self {
            pins: LakeSnapshotPins::new(),
            bindings: HashMap::new(),
            local_relations: HashMap::new(),
            site_builders: HashMap::new(),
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

    /// Registers an inline local relation execution plan keyed by `binding_id`.
    pub fn register_local_relation(
        &mut self,
        binding_id: impl Into<String>,
        plan: Arc<dyn ExecutionPlan>,
    ) {
        self.local_relations.insert(binding_id.into(), plan);
    }

    /// Registers an opaque site plan builder (`RelationKind::Extension` or `CommandKind::Action`).
    pub fn register_site_builder(&mut self, site: u32, builder: Arc<dyn PinnedPlanBuilder>) {
        self.site_builders.insert(site, builder);
    }

    /// Returns a previously pinned source by portable key.
    pub fn source(&self, key: &ResourceBindingKey) -> Option<&PinnedSource> {
        self.bindings.get(key)
    }

    pub fn local_relation(&self, binding_id: &str) -> Option<&Arc<dyn ExecutionPlan>> {
        self.local_relations.get(binding_id)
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

    /// Sweeps all provisional scopes and transfers reachable bindings into an immutable `ExecutionLease`.
    pub fn into_execution_lease(
        mut self,
        reachable_keys: &HashSet<ResourceBindingKey>,
    ) -> PlanBackendResult<ExecutionLease> {
        let bindings = reachable_keys
            .iter()
            .map(|key| {
                let pinned = self.bindings.remove(key).ok_or_else(|| {
                    PlanBackendError::MissingBinding(format!(
                        "source {}:{} (snapshot {:?}) is not bound in resource registry",
                        key.format, key.identifier, key.snapshot_version
                    ))
                })?;
                Ok((key.clone(), pinned))
            })
            .collect::<PlanBackendResult<HashMap<_, _>>>()?;
        self.bindings.clear();
        self.scopes.clear();
        Ok(ExecutionLease {
            bindings,
            local_relations: self.local_relations,
            site_builders: self.site_builders,
        })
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
    local_relations: HashMap<String, Arc<dyn ExecutionPlan>>,
    site_builders: HashMap<u32, Arc<dyn PinnedPlanBuilder>>,
}

impl ExecutionLease {
    pub fn empty() -> Self {
        Self {
            bindings: HashMap::new(),
            local_relations: HashMap::new(),
            site_builders: HashMap::new(),
        }
    }

    pub fn source(&self, key: &ResourceBindingKey) -> Option<&PinnedSource> {
        self.bindings.get(key)
    }

    pub fn local_relation(&self, binding_id: &str) -> Option<&Arc<dyn ExecutionPlan>> {
        self.local_relations.get(binding_id)
    }

    pub fn site_builder(&self, site: u32) -> Option<&Arc<dyn PinnedPlanBuilder>> {
        self.site_builders.get(&site)
    }

    pub fn len(&self) -> usize {
        self.bindings.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bindings.is_empty()
    }
}

/// Inputs passed to `FunctionKernels::bind_function` during analysis.
pub struct FunctionBindInput<'a> {
    pub session: &'a SessionContext,
    pub name: &'a [String],
    pub argument_fields: Vec<Arc<arrow_schema::Field>>,
    pub argument_constants: Vec<Option<ScalarValue>>,
    pub argument_names: Vec<String>,
    pub argument_aliases: Vec<Option<String>>,
    pub argument_lambdas: Vec<Option<Vec<String>>>,
    pub order_by_fields: Vec<Arc<arrow_schema::Field>>,
    pub is_distinct: bool,
    pub is_user_defined: bool,
    pub is_internal: Option<bool>,
    pub ignore_nulls: Option<bool>,
    pub has_filter: bool,
    pub has_order_by: bool,
    pub is_window: bool,
    pub is_generator: bool,
    pub ansi_mode: bool,
    pub session_timezone: String,
}

/// Result returned by `FunctionKernels::bind_function` for import into `PlanGraph`.
pub struct FunctionBindOutput {
    pub key_name: String,
    pub key_version: u32,
    pub primitive_name: String,
    pub primitive_version: u32,
    pub kind: FunctionKind,
    pub options: FunctionOptions,
    pub coercions: Vec<Option<arrow_schema::DataType>>,
    pub return_field: arrow_schema::Field,
    pub properties: ExpressionProperties,
}

/// Inputs passed to a scalar function kernel factory during execution plan assembly.
pub struct ScalarFunctionKernelContext {
    pub input_schema: Arc<arrow_schema::Schema>,
    pub argument_expressions: Vec<Arc<dyn PhysicalExpr>>,
    pub argument_fields: Vec<Arc<arrow_schema::Field>>,
    pub argument_constants: Vec<Option<ScalarValue>>,
    pub argument_names: Vec<String>,
    pub argument_aliases: Vec<Option<String>>,
    pub argument_lambdas: Vec<Option<Vec<String>>>,
    pub return_field: Arc<arrow_schema::Field>,
    pub ansi_mode: bool,
    pub session_timezone: String,
    pub operation_timestamp_microseconds: i64,
}

/// Executable physical scalar function kernel built from a versioned primitive.
pub struct ScalarFunctionKernel {
    pub expression: Arc<dyn PhysicalExpr>,
}

/// Inputs passed to an aggregate function kernel factory during execution plan assembly.
pub struct AggregateFunctionKernelContext {
    pub input_schema: Arc<arrow_schema::Schema>,
    pub argument_expressions: Vec<Arc<dyn PhysicalExpr>>,
    pub argument_fields: Vec<Arc<arrow_schema::Field>>,
    pub argument_constants: Vec<Option<ScalarValue>>,
    pub argument_names: Vec<String>,
    pub return_field: Arc<arrow_schema::Field>,
    pub is_distinct: bool,
    pub ignore_nulls: Option<bool>,
    pub filter: Option<Arc<dyn PhysicalExpr>>,
    pub order_by: Vec<PhysicalSortExpr>,
    pub ansi_mode: bool,
    pub session_timezone: String,
}

/// Executable physical aggregate function kernel.
pub struct AggregateFunctionKernel {
    pub aggregate: Option<Arc<AggregateFunctionExpr>>,
    pub filter: Option<Arc<dyn PhysicalExpr>>,
    pub post_expr: Option<Arc<dyn PhysicalExpr>>,
}

/// Inputs passed to a window function kernel factory during execution plan assembly.
pub struct WindowFunctionKernelContext {
    pub input_schema: Arc<arrow_schema::Schema>,
    pub argument_expressions: Vec<Arc<dyn PhysicalExpr>>,
    pub argument_fields: Vec<Arc<arrow_schema::Field>>,
    pub argument_constants: Vec<Option<ScalarValue>>,
    pub argument_names: Vec<String>,
    pub partition_by: Vec<Arc<dyn PhysicalExpr>>,
    pub order_by: Vec<PhysicalSortExpr>,
    pub window_frame: WindowFrame,
    pub return_field: Arc<arrow_schema::Field>,
    pub output_name: String,
    pub is_distinct: bool,
    pub ignore_nulls: Option<bool>,
    pub ansi_mode: bool,
    pub session_timezone: String,
}

/// Executable physical window function kernel.
pub struct WindowFunctionKernel {
    pub window_expr: Option<Arc<dyn WindowExpr>>,
    pub post_expr: Option<Arc<dyn PhysicalExpr>>,
}

/// Backend kernel lookup interface implemented by `FunctionPrimitiveRegistry` in `sail-plan-function`.
pub trait FunctionKernels: Send + Sync {
    fn supports_primitive(&self, name: &str, version: u32) -> bool;

    fn bind_function(
        &self,
        _input: &FunctionBindInput<'_>,
    ) -> PlanBackendResult<FunctionBindOutput> {
        Err(PlanBackendError::Unsupported(
            "external function binding is not supported by this kernel registry".to_string(),
        ))
    }

    fn build_scalar_kernel(
        &self,
        primitive_name: &str,
        primitive_version: u32,
        definition: &FunctionDefinition,
        context: &ScalarFunctionKernelContext,
    ) -> PlanBackendResult<ScalarFunctionKernel>;

    fn build_aggregate_kernel(
        &self,
        primitive_name: &str,
        primitive_version: u32,
        _definition: &FunctionDefinition,
        _context: &AggregateFunctionKernelContext,
    ) -> PlanBackendResult<AggregateFunctionKernel> {
        Err(PlanBackendError::MissingKernel {
            name: primitive_name.to_string(),
            version: primitive_version,
        })
    }

    fn build_window_kernel(
        &self,
        primitive_name: &str,
        primitive_version: u32,
        _definition: &FunctionDefinition,
        _context: &WindowFunctionKernelContext,
    ) -> PlanBackendResult<WindowFunctionKernel> {
        Err(PlanBackendError::MissingKernel {
            name: primitive_name.to_string(),
            version: primitive_version,
        })
    }

    fn resolve_table_function(
        &self,
        _name: &str,
    ) -> Option<Arc<datafusion::catalog::TableFunction>> {
        None
    }

    fn list_built_in_function_statuses(
        &self,
    ) -> Vec<sail_common_datafusion::catalog::FunctionStatus> {
        Vec::new()
    }
}
