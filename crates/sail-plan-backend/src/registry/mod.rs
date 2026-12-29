// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, RwLock};

use async_trait::async_trait;
use datafusion::datasource::TableProvider;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::prelude::SessionContext;
use datafusion_common::ScalarValue;
use datafusion_expr::{
    AggregateUDF, LogicalPlan, ReturnFieldArgs, ScalarUDF, TableProviderFilterPushDown, WindowFrame,
};
use datafusion_physical_expr::aggregate::AggregateFunctionExpr;
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_expr::window::WindowExpr;
use datafusion_physical_expr::{PhysicalExpr, PhysicalSortExpr};
use sail_plan_core::graph::{
    ExpressionProperties, FunctionDefinition, FunctionInvocationCapabilities, FunctionKind,
    FunctionOptions, PlanGraph, SemanticOptions, SnapshotId, SourceId,
};

use crate::arrow::require_symbol;
use crate::error::{PlanBackendError, PlanBackendResult};

pub const LEASED_UDF_PREFIX: &str = "sail.leased.udf.";
pub const LEASED_UDAF_PREFIX: &str = "sail.leased.udaf.";

/// Stable operation-scoped resource ID for one specialized dynamic UDF or UDAF implementation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BoundFunctionId(pub u64);

/// Immutable dynamic function implementation pinned to one operation and retained through execution.
#[derive(Clone)]
pub enum BoundFunctionImplementation {
    Scalar(Arc<ScalarUDF>),
    Aggregate(Arc<AggregateUDF>),
}

pub fn leased_udf_primitive_name(id: BoundFunctionId) -> String {
    format!("{LEASED_UDF_PREFIX}{}", id.0)
}

pub fn leased_udaf_primitive_name(id: BoundFunctionId) -> String {
    format!("{LEASED_UDAF_PREFIX}{}", id.0)
}

pub fn parse_leased_udf_id(primitive_name: &str) -> Option<BoundFunctionId> {
    primitive_name
        .strip_prefix(LEASED_UDF_PREFIX)?
        .parse::<u64>()
        .ok()
        .map(BoundFunctionId)
}

pub fn parse_leased_udaf_id(primitive_name: &str) -> Option<BoundFunctionId> {
    primitive_name
        .strip_prefix(LEASED_UDAF_PREFIX)?
        .parse::<u64>()
        .ok()
        .map(BoundFunctionId)
}

pub fn parse_leased_function_id(primitive_name: &str) -> Option<BoundFunctionId> {
    parse_leased_udf_id(primitive_name).or_else(|| parse_leased_udaf_id(primitive_name))
}

/// Read-only lookup for operation-pinned dynamic function implementations.
pub trait BoundFunctionLookup: Send + Sync {
    fn bound_function(&self, id: BoundFunctionId) -> Option<&BoundFunctionImplementation>;
}

/// Empty `BoundFunctionLookup` for callers without pinned dynamic functions.
pub struct EmptyBoundFunctions;

impl BoundFunctionLookup for EmptyBoundFunctions {
    fn bound_function(&self, _id: BoundFunctionId) -> Option<&BoundFunctionImplementation> {
        None
    }
}

/// Reachable host resources referenced by a finalized `PlanGraph`.
#[derive(Debug, Default)]
pub struct ReachableResources {
    pub sources: HashSet<ResourceBindingKey>,
    pub local_relations: HashSet<String>,
    pub site_builders: HashSet<u32>,
    pub bound_functions: HashSet<BoundFunctionId>,
}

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

/// Pinned execution plan builder for opaque relation extensions (`RelationKind::Extension`) and
/// native command sites.
#[async_trait]
pub trait PinnedPlanBuilder: Send + Sync {
    /// Returns true when the built plan holds a driver-local resource or non-serializable handle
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

static GLOBAL_BOUND_FUNCTION_COUNTER: OnceLock<Arc<AtomicU64>> = OnceLock::new();

fn global_bound_function_counter() -> Arc<AtomicU64> {
    Arc::clone(GLOBAL_BOUND_FUNCTION_COUNTER.get_or_init(|| Arc::new(AtomicU64::new(1))))
}

fn allocate_checked_u64(counter: &AtomicU64, label: &str) -> PlanBackendResult<u64> {
    let mut current = counter.load(Ordering::Relaxed);
    loop {
        let Some(next) = current.checked_add(1) else {
            return Err(PlanBackendError::InvalidArgument(format!(
                "{label} handle space exhausted"
            )));
        };
        match counter.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return Ok(current),
            Err(observed) => current = observed,
        }
    }
}

type ScopedEntries<T> = Vec<(u32, T)>;

/// Per-operation registry holding pinned table providers, local relations, site builders,
/// bound dynamic function implementations, snapshot pins, and speculative scopes.
#[derive(Clone)]
pub struct ResourceRegistry {
    operation_id: Option<u64>,
    pins: LakeSnapshotPins,
    bindings: HashMap<ResourceBindingKey, ScopedEntries<PinnedSource>>,
    local_relations: HashMap<String, ScopedEntries<Arc<dyn ExecutionPlan>>>,
    site_builders: HashMap<u32, ScopedEntries<Arc<dyn PinnedPlanBuilder>>>,
    bound_functions: HashMap<BoundFunctionId, BoundFunctionImplementation>,
    next_bound_function_id: Arc<AtomicU64>,
    scopes: HashMap<u32, HashSet<ResourceBindingKey>>,
    local_relation_scopes: HashMap<u32, HashSet<String>>,
    site_builder_scopes: HashMap<u32, HashSet<u32>>,
    bound_function_scopes: HashMap<u32, HashSet<BoundFunctionId>>,
}

impl ResourceRegistry {
    pub fn new() -> Self {
        Self {
            operation_id: None,
            pins: LakeSnapshotPins::new(),
            bindings: HashMap::new(),
            local_relations: HashMap::new(),
            site_builders: HashMap::new(),
            bound_functions: HashMap::new(),
            next_bound_function_id: global_bound_function_counter(),
            scopes: HashMap::new(),
            local_relation_scopes: HashMap::new(),
            site_builder_scopes: HashMap::new(),
            bound_function_scopes: HashMap::new(),
        }
    }

    /// Creates a resource registry bound to the originating `operation_id` so the resulting
    /// `ExecutionLease` rejects mismatched plans at backend construction.
    pub fn for_operation(operation_id: u64) -> Self {
        let mut reg = Self::new();
        reg.operation_id = Some(operation_id);
        reg
    }

    /// Creates an isolated child registry bound to `child_operation_id` that shares monotonic
    /// bound-function ID allocation so sibling operations never allocate colliding handles.
    pub fn new_child(&self, child_operation_id: u64) -> Self {
        Self {
            operation_id: Some(child_operation_id),
            pins: self.pins.clone(),
            bindings: HashMap::new(),
            local_relations: HashMap::new(),
            site_builders: HashMap::new(),
            bound_functions: HashMap::new(),
            next_bound_function_id: Arc::clone(&self.next_bound_function_id),
            scopes: HashMap::new(),
            local_relation_scopes: HashMap::new(),
            site_builder_scopes: HashMap::new(),
            bound_function_scopes: HashMap::new(),
        }
    }

    /// Creates a child registry bound to `child_operation_id` that inherits already-pinned
    /// resources while isolating newly allocated provisional resources and sharing monotonic
    /// bound-function ID allocation.
    pub fn fork_with_pinned_resources(&self, child_operation_id: u64) -> Self {
        let mut child = self.clone();
        child.operation_id = Some(child_operation_id);
        child.next_bound_function_id = Arc::clone(&self.next_bound_function_id);
        child
    }

    /// Overrides the bound-function counter starting value for exhaustion testing without
    /// mutating the global counter.
    pub fn with_bound_function_counter_start(mut self, start: u64) -> Self {
        self.next_bound_function_id = Arc::new(AtomicU64::new(start));
        self
    }

    pub fn operation_id(&self) -> Option<u64> {
        self.operation_id
    }

    pub fn pins(&self) -> &LakeSnapshotPins {
        &self.pins
    }

    /// Registers a pinned source under `scope_id`.
    pub fn register_source(&mut self, scope_id: u32, source: PinnedSource) {
        let key = source.binding_key.clone();
        upsert_scoped_entry(&mut self.bindings, key.clone(), scope_id, source);
        self.scopes.entry(scope_id).or_default().insert(key);
    }

    /// Registers an inline local relation execution plan keyed by `binding_id` under `scope_id`.
    pub fn register_local_relation(
        &mut self,
        scope_id: u32,
        binding_id: impl Into<String>,
        plan: Arc<dyn ExecutionPlan>,
    ) {
        let key = binding_id.into();
        upsert_scoped_entry(&mut self.local_relations, key.clone(), scope_id, plan);
        self.local_relation_scopes
            .entry(scope_id)
            .or_default()
            .insert(key);
    }

    /// Registers a pinned site plan builder (`RelationKind::Extension` or native command site)
    /// under `scope_id`.
    pub fn register_site_builder(
        &mut self,
        scope_id: u32,
        site: u32,
        builder: Arc<dyn PinnedPlanBuilder>,
    ) {
        upsert_scoped_entry(&mut self.site_builders, site, scope_id, builder);
        self.site_builder_scopes
            .entry(scope_id)
            .or_default()
            .insert(site);
    }

    /// Pins a specialized dynamic function implementation under `scope_id` and returns its stable ID.
    pub fn register_bound_function(
        &mut self,
        scope_id: u32,
        implementation: BoundFunctionImplementation,
    ) -> PlanBackendResult<BoundFunctionId> {
        let raw_id = allocate_checked_u64(&self.next_bound_function_id, "bound function")?;
        let id = BoundFunctionId(raw_id);
        self.bound_functions.insert(id, implementation);
        self.bound_function_scopes
            .entry(scope_id)
            .or_default()
            .insert(id);
        Ok(id)
    }

    /// Returns a previously pinned source by portable key.
    pub fn source(&self, key: &ResourceBindingKey) -> Option<&PinnedSource> {
        self.bindings
            .get(key)
            .and_then(|entries| entries.last().map(|(_, value)| value))
    }

    pub fn local_relation(&self, binding_id: &str) -> Option<&Arc<dyn ExecutionPlan>> {
        self.local_relations
            .get(binding_id)
            .and_then(|entries| entries.last().map(|(_, value)| value))
    }

    pub fn site_builder(&self, site: u32) -> Option<&Arc<dyn PinnedPlanBuilder>> {
        self.site_builders
            .get(&site)
            .and_then(|entries| entries.last().map(|(_, value)| value))
    }

    pub fn bound_function(&self, id: BoundFunctionId) -> Option<&BoundFunctionImplementation> {
        self.bound_functions.get(&id)
    }

    pub fn source_count(&self) -> usize {
        self.bindings.len()
    }

    pub fn local_relation_count(&self) -> usize {
        self.local_relations.len()
    }

    pub fn site_builder_count(&self) -> usize {
        self.site_builders.len()
    }

    pub fn bound_function_count(&self) -> usize {
        self.bound_functions.len()
    }

    /// Retires a speculative resource scope, releasing bindings no longer referenced by any active scope.
    pub fn retire_scope(&mut self, scope_id: u32) {
        if let Some(removed) = self.scopes.remove(&scope_id) {
            for key in removed {
                remove_scoped_entry(&mut self.bindings, &key, scope_id);
            }
        }
        if let Some(removed) = self.local_relation_scopes.remove(&scope_id) {
            for key in removed {
                remove_scoped_entry(&mut self.local_relations, &key, scope_id);
            }
        }
        if let Some(removed) = self.site_builder_scopes.remove(&scope_id) {
            for key in removed {
                remove_scoped_entry(&mut self.site_builders, &key, scope_id);
            }
        }
        if let Some(removed) = self.bound_function_scopes.remove(&scope_id) {
            for key in removed {
                let still_used = self
                    .bound_function_scopes
                    .values()
                    .any(|keys| keys.contains(&key));
                if !still_used {
                    self.bound_functions.remove(&key);
                }
            }
        }
    }

    /// Sweeps all provisional scopes and transfers only reachable bindings into an immutable `ExecutionLease`.
    pub fn into_execution_lease(
        mut self,
        reachable: &ReachableResources,
    ) -> PlanBackendResult<ExecutionLease> {
        let bindings = reachable
            .sources
            .iter()
            .map(|key| {
                let pinned =
                    take_active_scoped_entry(&mut self.bindings, key).ok_or_else(|| {
                        PlanBackendError::MissingBinding(format!(
                            "source {}:{} (snapshot {:?}) is not bound in resource registry",
                            key.format, key.identifier, key.snapshot_version
                        ))
                    })?;
                Ok((key.clone(), pinned))
            })
            .collect::<PlanBackendResult<HashMap<_, _>>>()?;
        let local_relations = reachable
            .local_relations
            .iter()
            .map(|key| {
                let plan =
                    take_active_scoped_entry(&mut self.local_relations, key).ok_or_else(|| {
                        PlanBackendError::MissingBinding(format!(
                            "local relation '{key}' is not bound in resource registry"
                        ))
                    })?;
                Ok((key.clone(), plan))
            })
            .collect::<PlanBackendResult<HashMap<_, _>>>()?;
        let site_builders = reachable
            .site_builders
            .iter()
            .map(|&site| {
                let builder =
                    take_active_scoped_entry(&mut self.site_builders, &site).ok_or_else(|| {
                        PlanBackendError::MissingBinding(format!(
                            "site builder {site} is not bound in resource registry"
                        ))
                    })?;
                Ok((site, builder))
            })
            .collect::<PlanBackendResult<HashMap<_, _>>>()?;
        let bound_functions = reachable
            .bound_functions
            .iter()
            .map(|&id| {
                let implementation = self.bound_functions.remove(&id).ok_or_else(|| {
                    PlanBackendError::MissingBinding(format!(
                        "bound function {} is not registered in resource registry",
                        id.0
                    ))
                })?;
                Ok((id, implementation))
            })
            .collect::<PlanBackendResult<HashMap<_, _>>>()?;
        self.bindings.clear();
        self.local_relations.clear();
        self.site_builders.clear();
        self.bound_functions.clear();
        self.scopes.clear();
        self.local_relation_scopes.clear();
        self.site_builder_scopes.clear();
        self.bound_function_scopes.clear();
        Ok(ExecutionLease {
            operation_id: self.operation_id,
            bindings,
            local_relations,
            site_builders,
            bound_functions,
        })
    }
}

impl BoundFunctionLookup for ResourceRegistry {
    fn bound_function(&self, id: BoundFunctionId) -> Option<&BoundFunctionImplementation> {
        self.bound_functions.get(&id)
    }
}

impl Default for ResourceRegistry {
    fn default() -> Self {
        Self::new()
    }
}

fn upsert_scoped_entry<K, V>(map: &mut HashMap<K, Vec<(u32, V)>>, key: K, scope_id: u32, value: V)
where
    K: std::hash::Hash + Eq,
{
    let entries = map.entry(key).or_default();
    if let Some((_, existing)) = entries.iter_mut().find(|(scope, _)| *scope == scope_id) {
        *existing = value;
    } else {
        entries.push((scope_id, value));
    }
}

fn remove_scoped_entry<K, V>(map: &mut HashMap<K, Vec<(u32, V)>>, key: &K, scope_id: u32)
where
    K: std::hash::Hash + Eq,
{
    if let Some(entries) = map.get_mut(key) {
        entries.retain(|(scope, _)| *scope != scope_id);
        if entries.is_empty() {
            map.remove(key);
        }
    }
}

fn take_active_scoped_entry<K, V>(map: &mut HashMap<K, Vec<(u32, V)>>, key: &K) -> Option<V>
where
    K: std::hash::Hash + Eq,
{
    map.remove(key)
        .and_then(|mut entries| entries.pop().map(|(_, value)| value))
}

/// Immutable lease retaining only the pinned provider, local relation, site builder, and dynamic
/// function bindings reachable by an admitted plan.
pub struct ExecutionLease {
    operation_id: Option<u64>,
    bindings: HashMap<ResourceBindingKey, PinnedSource>,
    local_relations: HashMap<String, Arc<dyn ExecutionPlan>>,
    site_builders: HashMap<u32, Arc<dyn PinnedPlanBuilder>>,
    bound_functions: HashMap<BoundFunctionId, BoundFunctionImplementation>,
}

impl ExecutionLease {
    pub fn empty() -> Self {
        Self {
            operation_id: None,
            bindings: HashMap::new(),
            local_relations: HashMap::new(),
            site_builders: HashMap::new(),
            bound_functions: HashMap::new(),
        }
    }

    pub fn operation_id(&self) -> Option<u64> {
        self.operation_id
    }

    pub fn has_any_resources(&self) -> bool {
        !self.bindings.is_empty()
            || !self.local_relations.is_empty()
            || !self.site_builders.is_empty()
            || !self.bound_functions.is_empty()
    }

    /// Validates that this lease belongs to the same planning operation as `graph`.
    pub fn validate_provenance(
        &self,
        graph: &sail_plan_core::graph::PlanGraph,
    ) -> PlanBackendResult<()> {
        if let Some(lease_op) = self.operation_id {
            let plan_op = graph.context().operation_id;
            if lease_op != plan_op {
                return Err(PlanBackendError::Admission(format!(
                    "execution lease provenance mismatch: lease belongs to operation {lease_op}, \
                     plan belongs to operation {plan_op}"
                )));
            }
        } else if self.has_any_resources() {
            return Err(PlanBackendError::Admission(
                "execution lease with resources is missing operation provenance".to_string(),
            ));
        }
        Ok(())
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

    pub fn bound_function(&self, id: BoundFunctionId) -> Option<&BoundFunctionImplementation> {
        self.bound_functions.get(&id)
    }

    pub fn len(&self) -> usize {
        self.bindings.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bindings.is_empty()
    }

    pub fn local_relation_count(&self) -> usize {
        self.local_relations.len()
    }

    pub fn site_builder_count(&self) -> usize {
        self.site_builders.len()
    }

    pub fn bound_function_count(&self) -> usize {
        self.bound_functions.len()
    }
}

impl BoundFunctionLookup for ExecutionLease {
    fn bound_function(&self, id: BoundFunctionId) -> Option<&BoundFunctionImplementation> {
        self.bound_functions.get(&id)
    }
}

/// Operation-scoped Spark function policy options carried into binding and execution factories.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FunctionPolicyOptions {
    pub case_sensitive: bool,
    pub map_key_dedup_policy_last_win: bool,
    pub legacy_size_of_null: bool,
    pub json_generator_ignore_null_fields: bool,
    pub legacy_allow_parameterless_count: bool,
}

impl Default for FunctionPolicyOptions {
    fn default() -> Self {
        Self {
            case_sensitive: false,
            map_key_dedup_policy_last_win: false,
            legacy_size_of_null: true,
            json_generator_ignore_null_fields: true,
            legacy_allow_parameterless_count: false,
        }
    }
}

impl FunctionPolicyOptions {
    pub fn from_semantic(semantic: &SemanticOptions) -> Self {
        Self {
            case_sensitive: semantic.case_sensitive,
            map_key_dedup_policy_last_win: semantic.map_key_dedup_policy_last_win,
            legacy_size_of_null: semantic.legacy_size_of_null,
            json_generator_ignore_null_fields: semantic.json_generator_ignore_null_fields,
            legacy_allow_parameterless_count: semantic.legacy_allow_parameterless_count,
        }
    }
}

/// Explicit evaluation stability classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionStability {
    Immutable,
    QueryStable,
    Volatile,
}

/// Explicit fallibility classification for built-in and registered functions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionFallibility {
    /// Total function that does not fail for well-typed inputs regardless of ANSI mode.
    Never,
    /// Can fail on invalid or overflowing inputs when ANSI mode is enabled.
    InAnsiMode,
    /// Can fail regardless of ANSI mode.
    Always,
}

impl FunctionFallibility {
    pub const fn is_fallible(self, ansi_mode: bool) -> bool {
        match self {
            Self::Never => false,
            Self::InAnsiMode => ansi_mode,
            Self::Always => true,
        }
    }
}

/// Namespace resolution policy for a function reference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionNamespace {
    SystemBuiltin,
    Default,
}

/// Ordered candidate step in the Spark-compatible function lookup policy produced by
/// `FunctionKernels::plan_function_lookup`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FunctionLookupStep {
    /// Operation-wide inline user-defined function handle (never falls back).
    InlineUdf(u32),
    /// Catalog-registered user function (`spark.udf.register`, `spark.udtf.register`).
    CatalogFunction {
        raw_name: String,
        canonical_name: String,
    },
    /// Session-registered DataFusion UDAF / UDF.
    SessionFunction {
        raw_name: String,
        canonical_name: String,
    },
    /// Authoritative built-in function discovered from `FunctionResolver`.
    Builtin(DiscoveredFunction),
}

/// Built-in or resolved function discovery metadata returned by `FunctionKernels::discover_function`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredFunction {
    pub canonical_name: String,
    pub namespace: FunctionNamespace,
    pub capabilities: FunctionInvocationCapabilities,
    pub stability: FunctionStability,
    pub foldable_at_plan_time: bool,
    pub strict: bool,
    pub fallibility: FunctionFallibility,
    pub is_public: bool,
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
    pub operation_timestamp_microseconds: i64,
    pub default_catalog: Option<String>,
    pub default_database: Option<Vec<String>>,
    pub session_user_id: String,
    pub policy_options: FunctionPolicyOptions,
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
    pub folded_literal: Option<ScalarValue>,
    pub expansion: Option<Box<sail_plan_core::graph::ExpressionFragment>>,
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
    pub policy_options: FunctionPolicyOptions,
    pub bound_function: Option<BoundFunctionImplementation>,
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
    pub policy_options: FunctionPolicyOptions,
    pub bound_function: Option<BoundFunctionImplementation>,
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
    pub policy_options: FunctionPolicyOptions,
    pub bound_function: Option<BoundFunctionImplementation>,
}

/// Executable physical window function kernel.
pub struct WindowFunctionKernel {
    pub window_expr: Option<Arc<dyn WindowExpr>>,
    pub post_expr: Option<Arc<dyn PhysicalExpr>>,
}

/// Backend kernel lookup interface implemented by `FunctionPrimitiveRegistry` in `sail-plan-function`.
pub trait FunctionKernels: Send + Sync {
    /// Discovers built-in function capabilities, evaluation stability, and namespace policy for
    /// `name` without mutating session state.
    fn discover_function(
        &self,
        _name: &[String],
        _is_internal: Option<bool>,
    ) -> Option<DiscoveredFunction> {
        None
    }

    /// Returns the authoritative ordered candidate sequence for resolving a function or table
    /// function reference under Spark-compatible namespace precedence rules.
    fn plan_function_lookup(
        &self,
        name: &[String],
        inline_id: Option<u32>,
        is_user_defined: bool,
        is_internal: Option<bool>,
    ) -> Vec<FunctionLookupStep> {
        if let Some(id) = inline_id {
            return vec![FunctionLookupStep::InlineUdf(id)];
        }
        let discovered = self.discover_function(name, is_internal);
        let explicit_system = is_internal == Some(true)
            || discovered
                .as_ref()
                .is_some_and(|d| d.namespace == FunctionNamespace::SystemBuiltin);
        if explicit_system {
            return discovered
                .into_iter()
                .map(FunctionLookupStep::Builtin)
                .collect();
        }
        let mut steps = Vec::new();
        if let [raw] = name {
            let canonical = raw.to_ascii_lowercase();
            steps.push(FunctionLookupStep::CatalogFunction {
                raw_name: raw.clone(),
                canonical_name: canonical.clone(),
            });
            if is_user_defined {
                steps.push(FunctionLookupStep::SessionFunction {
                    raw_name: raw.clone(),
                    canonical_name: canonical.clone(),
                });
            }
            if let Some(d) = discovered {
                steps.push(FunctionLookupStep::Builtin(d));
            }
            if !is_user_defined {
                steps.push(FunctionLookupStep::SessionFunction {
                    raw_name: raw.clone(),
                    canonical_name: canonical,
                });
            }
        } else if let Some(d) = discovered {
            steps.push(FunctionLookupStep::Builtin(d));
        }
        steps
    }

    fn bind_function(
        &self,
        _input: &FunctionBindInput<'_>,
    ) -> PlanBackendResult<FunctionBindOutput> {
        Err(PlanBackendError::Unsupported(
            "external function binding is not supported by this kernel registry".to_string(),
        ))
    }

    fn infer_scalar_udf_field(
        &self,
        udf: Arc<ScalarUDF>,
        input: &FunctionBindInput<'_>,
    ) -> PlanBackendResult<arrow_schema::Field> {
        let scalar_refs: Vec<Option<&ScalarValue>> = input
            .argument_constants
            .iter()
            .map(|c| c.as_ref())
            .collect();
        let field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &input.argument_fields,
            scalar_arguments: &scalar_refs,
        })?;
        Ok(field.as_ref().clone())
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
