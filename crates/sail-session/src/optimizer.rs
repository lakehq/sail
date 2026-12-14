// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::optimizer::{AnalyzerRule, OptimizerRule};

mod file_metadata;
mod input_file_metadata;

pub fn default_analyzer_rules() -> Vec<Arc<dyn AnalyzerRule + Send + Sync>> {
    let mut rules = sail_logical_optimizer::default_analyzer_rules();
    rules.push(Arc::new(input_file_metadata::ResolveInputFileMetadata));
    rules
}

pub fn default_optimizer_rules() -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    let mut rules: Vec<Arc<dyn OptimizerRule + Send + Sync>> =
        sail_logical_optimizer::default_optimizer_rules()
            .into_iter()
            .filter(|r| r.name() != "push_down_leaf_projections")
            .collect();
    rules.push(Arc::new(file_metadata::PruneFileMetadata));
    rules
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_rules_skip_leaf_projection_pushdown() {
        let rules = default_optimizer_rules();
        assert!(
            !rules
                .iter()
                .any(|rule| rule.name() == "push_down_leaf_projections")
        );
    }
}
