// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use sail_physical_plan::cluster_topology::normalize_cluster_topology;

#[derive(Debug, Default)]
pub struct NormalizeClusterTopology;

impl NormalizeClusterTopology {
    pub fn new() -> Self {
        Self
    }
}

impl PhysicalOptimizerRule for NormalizeClusterTopology {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        normalize_cluster_topology(plan)
    }

    fn name(&self) -> &str {
        "NormalizeClusterTopology"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
