// SPDX-License-Identifier: Apache-2.0

mod driver;
mod expression;
mod literal;

use std::sync::Arc;

use arrow_schema::Schema;
use sail_plan_backend::registry::{ExecutionLease, FunctionKernels};
use sail_plan_core::graph::{ExplainMode, PlanGraph};
use sail_plan_engine::schedule::{PhysicalPlan, PlanningStep};

pub(crate) use crate::compile::driver::{
    StepObserver, analyze_graph_with_operation_observed, compile_graph_with_operation_observed,
};
pub use crate::compile::driver::{
    analyze, analyze_with_origins_and_metrics, collect_reachable_resources, compile,
    compile_graph_with_operation, compile_graph_with_operation_metrics,
    compile_observed_with_operation, optimize, optimize_observed_with_operation,
    optimize_with_origins_and_metrics,
};
pub use crate::compile::expression::{
    AnalyzedExpressionBatch, ExpressionAnalysisItem, ExpressionSchemaBinding, analyze_expressions,
};
pub(crate) use crate::compile::literal::{scalar_value_to_expression, scalar_value_to_fragment};
use crate::diagnostics::OriginMap;

/// External request counts observed during a single `PlanningOperation`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlanningMetrics {
    pub source_requests: usize,
    pub discovery_requests: usize,
    pub pivot_requests: usize,
    pub function_bind_requests: usize,
    pub command_analysis_requests: usize,
    pub scan_read_requests: usize,
    pub command_prepare_requests: usize,
}

/// Observation options controlling which read-only graph snapshots are captured during
/// single-operation compilation for `EXPLAIN` or tracing.
#[derive(Debug, Clone, Copy, Default)]
pub struct ExplainObservationOptions {
    pub capture_input: bool,
    pub capture_analyzed: bool,
    pub record_steps: bool,
}

impl ExplainObservationOptions {
    pub fn for_mode(mode: ExplainMode) -> Self {
        match mode {
            ExplainMode::Unspecified | ExplainMode::Simple | ExplainMode::Codegen => {
                Self::default()
            }
            ExplainMode::Extended
            | ExplainMode::Cost
            | ExplainMode::Formatted
            | ExplainMode::Analyze => Self {
                capture_input: false,
                capture_analyzed: true,
                record_steps: false,
            },
            ExplainMode::Verbose => Self {
                capture_input: true,
                capture_analyzed: true,
                record_steps: true,
            },
        }
    }

    pub fn any(self) -> bool {
        self.capture_input || self.capture_analyzed || self.record_steps
    }
}

/// Read-only planning snapshots captured strictly when requested by an `Explain` root or
/// explicit observed compilation. Ordinary non-explain executions keep this `None` with zero
/// snapshot overhead.
#[derive(Debug, Clone, Default)]
pub struct ExplainObservations {
    pub input_graph: Option<String>,
    pub analyzed_graph: Option<String>,
    pub steps: Vec<(PlanningStep, String)>,
}

/// Output of compiling a plan through one observable `PlanningOperation`.
pub struct ObservedCompiledPlan {
    pub compiled: CompiledPlan,
    pub input_graph: Option<String>,
    pub analyzed_graph: Option<String>,
    pub steps: Vec<(PlanningStep, String)>,
    pub metrics: PlanningMetrics,
}

/// Result of compiling a query plan through the unified engine into an opaque `PhysicalPlan`
/// paired with its `ExecutionLease` and `FunctionKernels`.
pub struct CompiledPlan {
    pub plan: PhysicalPlan,
    pub lease: ExecutionLease,
    pub kernels: Arc<dyn FunctionKernels>,
    pub output_schema: Arc<Schema>,
    pub origins: OriginMap,
    pub(crate) observations: Option<ExplainObservations>,
}

impl CompiledPlan {
    pub fn graph(&self) -> &PlanGraph {
        self.plan.graph()
    }

    pub fn lease(&self) -> &ExecutionLease {
        &self.lease
    }

    pub fn kernels(&self) -> &dyn FunctionKernels {
        self.kernels.as_ref()
    }

    pub fn output_schema(&self) -> &Arc<Schema> {
        &self.output_schema
    }

    pub fn observations(&self) -> Option<&ExplainObservations> {
        self.observations.as_ref()
    }
}
