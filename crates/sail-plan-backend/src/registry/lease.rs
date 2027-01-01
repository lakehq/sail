// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::physical_plan::ExecutionPlan;
use sail_plan_core::graph::PlanGraph;

use crate::error::{PlanBackendError, PlanBackendResult};
use crate::registry::function::{
    BoundFunctionId, BoundFunctionImplementation, BoundFunctionLookup,
};
use crate::registry::pin::{PinnedPlanBuilder, PinnedSource, ResourceBindingKey};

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
    pub(crate) fn new(
        operation_id: Option<u64>,
        bindings: HashMap<ResourceBindingKey, PinnedSource>,
        local_relations: HashMap<String, Arc<dyn ExecutionPlan>>,
        site_builders: HashMap<u32, Arc<dyn PinnedPlanBuilder>>,
        bound_functions: HashMap<BoundFunctionId, BoundFunctionImplementation>,
    ) -> Self {
        Self {
            operation_id,
            bindings,
            local_relations,
            site_builders,
            bound_functions,
        }
    }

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
    pub fn validate_provenance(&self, graph: &PlanGraph) -> PlanBackendResult<()> {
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
