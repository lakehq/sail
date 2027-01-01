// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use datafusion::physical_plan::ExecutionPlan;

use crate::error::{PlanBackendError, PlanBackendResult};
use crate::registry::function::{
    BoundFunctionId, BoundFunctionImplementation, BoundFunctionLookup,
};
use crate::registry::lease::ExecutionLease;
use crate::registry::pin::{LakeSnapshotPins, PinnedPlanBuilder, PinnedSource, ResourceBindingKey};

/// Reachable host resources referenced by a finalized `PlanGraph`.
#[derive(Debug, Default)]
pub struct ReachableResources {
    pub sources: HashSet<ResourceBindingKey>,
    pub local_relations: HashSet<String>,
    pub site_builders: HashSet<u32>,
    pub bound_functions: HashSet<BoundFunctionId>,
}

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

    pub fn next_unique_binding_nonce(&self) -> u64 {
        self.next_bound_function_id.fetch_add(1, Ordering::Relaxed)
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

    /// Registers a pinned site plan builder (`RelationKind::Extension` or command site)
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
        Ok(ExecutionLease::new(
            self.operation_id,
            bindings,
            local_relations,
            site_builders,
            bound_functions,
        ))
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

type ScopedEntries<T> = Vec<(u32, T)>;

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

fn upsert_scoped_entry<K, V>(map: &mut HashMap<K, Vec<(u32, V)>>, key: K, scope_id: u32, value: V)
where
    K: Hash + Eq,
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
    K: Hash + Eq,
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
    K: Hash + Eq,
{
    map.remove(key)
        .and_then(|mut entries| entries.pop().map(|(_, value)| value))
}
