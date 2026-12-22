// SPDX-License-Identifier: Apache-2.0

use std::sync::atomic::{AtomicU64, Ordering};

use datafusion::prelude::SessionContext;
use sail_plan_core::graph::context::{PlanContext, PlanningOptions, SemanticOptions};

static NEXT_OPERATION_ID: AtomicU64 = AtomicU64::new(1);

/// Service-level planning configuration captured once at the start of an operation.
#[derive(Debug, Clone)]
pub struct ServicePlanConfig {
    pub default_table_file_format: String,
    pub case_sensitive: bool,
    pub ansi_mode: bool,
    pub enable_predicate_simplification: bool,
    pub enable_filter_pushdown: bool,
    pub enable_projection_pruning: bool,
    pub max_rewrite_steps: u32,
    pub max_requests: u32,
    pub max_optimization_rounds: u32,
}

impl Default for ServicePlanConfig {
    fn default() -> Self {
        let planning = PlanningOptions::default();
        let semantic = SemanticOptions::default();
        Self {
            default_table_file_format: "parquet".to_string(),
            case_sensitive: semantic.case_sensitive,
            ansi_mode: semantic.ansi_mode,
            enable_predicate_simplification: planning.enable_predicate_simplification,
            enable_filter_pushdown: planning.enable_filter_pushdown,
            enable_projection_pruning: planning.enable_projection_pruning,
            max_rewrite_steps: planning.max_rewrite_steps,
            max_requests: planning.max_requests,
            max_optimization_rounds: planning.max_optimization_rounds,
        }
    }
}

impl ServicePlanConfig {
    /// Captures immutable planning options from the current `SessionContext`.
    pub fn from_session(context: &SessionContext) -> Self {
        let state = context.state();
        let options = state.config_options();
        Self {
            case_sensitive: !options.sql_parser.enable_ident_normalization,
            ..Self::default()
        }
    }

    /// Allocates a fresh `PlanContext` with a monotonic operation ID for one planning run.
    pub fn next_plan_context(&self) -> PlanContext {
        let operation_id = NEXT_OPERATION_ID.fetch_add(1, Ordering::Relaxed);
        let default_planning = PlanningOptions::default();
        PlanContext {
            operation_id,
            registry_version: 1,
            semantic: SemanticOptions {
                ansi_mode: self.ansi_mode,
                case_sensitive: self.case_sensitive,
                operation_timestamp_micros: 0,
            },
            planning: PlanningOptions {
                batch_size: default_planning.batch_size,
                target_partitions: default_planning.target_partitions,
                enable_predicate_simplification: self.enable_predicate_simplification,
                enable_filter_pushdown: self.enable_filter_pushdown,
                enable_projection_pruning: self.enable_projection_pruning,
                max_graph_nodes: default_planning.max_graph_nodes,
                max_rewrite_steps: self.max_rewrite_steps,
                max_requests: self.max_requests,
                max_optimization_rounds: self.max_optimization_rounds,
            },
        }
    }
}
