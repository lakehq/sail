// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, OnceLock};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::prelude::SessionContext;
use sail_common::config::PlannerMode;
use sail_common_datafusion::extension::{SessionExtension, SessionExtensionAccessor};
use sail_plan_backend::registry::FunctionKernels;
use sail_plan_core::graph::{ExplainMode, PlanGraph};
use sail_plan_function::registry::FunctionPrimitiveRegistry;
use sail_plan_service::config::ServicePlanConfig;
use sail_plan_service::diagnostics::OriginMap;
use sail_plan_service::error::PlanServiceResult;
use sail_plan_service::execute::{
    BuiltExecutionPlan, analyze_graph_schema_with_origins, build_graph_with_operation,
    execute_built_plan,
};
use sail_plan_service::explain::explain_graph_with_operation;
use sail_plan_service::operation::PlanningOperation;

static FUNCTION_PRIMITIVES: OnceLock<Arc<FunctionPrimitiveRegistry>> = OnceLock::new();

/// Returns the process-wide immutable registry of built-in function primitives.
pub fn global_function_primitives() -> Arc<FunctionPrimitiveRegistry> {
    Arc::clone(
        FUNCTION_PRIMITIVES.get_or_init(|| Arc::new(FunctionPrimitiveRegistry::with_builtins())),
    )
}

/// Unified planner handle installed on a session when `AppConfig.planner` is `Unified`.
///
/// Exposes only portable `PlanGraph` and `ExplainMode` operations. Callers translating
/// from Sail spec use `sail_plan_service::migration` at the upstream adapter boundary.
#[derive(Clone)]
pub struct UnifiedPlanner {
    kernels: Arc<FunctionPrimitiveRegistry>,
}

impl UnifiedPlanner {
    pub fn new() -> Self {
        Self {
            kernels: global_function_primitives(),
        }
    }

    pub fn kernels(&self) -> Arc<dyn FunctionKernels> {
        Arc::clone(&self.kernels) as Arc<dyn FunctionKernels>
    }

    pub fn kernels_for_config(&self, _config: &ServicePlanConfig) -> Arc<dyn FunctionKernels> {
        self.kernels()
    }

    /// Creates a `PlanningOperation` bound to the immutable function registry of this
    /// planner.
    pub fn new_operation(
        &self,
        context: &SessionContext,
        configuration: &ServicePlanConfig,
    ) -> PlanningOperation {
        PlanningOperation::new(
            context,
            configuration,
            self.kernels_for_config(configuration),
        )
    }

    /// Compiles and builds an executable `BuiltExecutionPlan` from a `PlanGraph`.
    pub async fn build_graph_with_placement(
        &self,
        op: PlanningOperation,
        origins: OriginMap,
        graph: PlanGraph,
    ) -> PlanServiceResult<BuiltExecutionPlan> {
        build_graph_with_operation(op, origins, graph).await
    }

    /// Executes a `BuiltExecutionPlan` respecting its authoritative `TaskPlacement`.
    pub async fn execute_built_plan(
        &self,
        context: &SessionContext,
        built: BuiltExecutionPlan,
    ) -> PlanServiceResult<SendableRecordBatchStream> {
        execute_built_plan(context, built).await
    }

    /// Analyzes a `PlanGraph` and returns its Arrow output schema without executing.
    pub async fn analyze_graph_schema(
        &self,
        op: &mut PlanningOperation,
        origins: &mut OriginMap,
        graph: PlanGraph,
    ) -> PlanServiceResult<SchemaRef> {
        analyze_graph_schema_with_origins(op, origins, graph).await
    }

    /// Explains a `PlanGraph` under `mode` without executing side effects.
    pub async fn explain_graph(
        &self,
        op: PlanningOperation,
        origins: OriginMap,
        graph: PlanGraph,
        mode: ExplainMode,
    ) -> PlanServiceResult<String> {
        explain_graph_with_operation(op, origins, graph, mode).await
    }
}

impl Default for UnifiedPlanner {
    fn default() -> Self {
        Self::new()
    }
}

/// Session-scoped planner selector installed by `ServerSessionFactory`.
#[derive(Clone)]
pub enum Planner {
    Legacy,
    Unified(UnifiedPlanner),
}

impl Planner {
    pub fn from_mode(mode: PlannerMode) -> Self {
        match mode {
            PlannerMode::Legacy => Self::Legacy,
            PlannerMode::Unified => Self::Unified(UnifiedPlanner::new()),
        }
    }

    /// Returns the session `Planner`, defaulting to `Planner::Legacy` when absent.
    pub fn from_context(context: &SessionContext) -> Arc<Self> {
        context
            .extension::<Self>()
            .unwrap_or_else(|_| Arc::new(Self::Legacy))
    }
}

impl SessionExtension for Planner {
    fn name() -> &'static str {
        "Planner"
    }
}
