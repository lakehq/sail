// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, OnceLock};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
pub use sail_catalog::error::CatalogError;
use sail_common::config::PlannerMode;
use sail_common::spec;
use sail_common_datafusion::extension::{SessionExtension, SessionExtensionAccessor};
pub use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::registry::FunctionKernels;
use sail_plan_function::registry::FunctionPrimitiveRegistry;
pub use sail_plan_service::config::{ServicePlanConfig, StoreAssignmentPolicy};
pub use sail_plan_service::error::{PlanServiceError, PlanServiceResult};
use sail_plan_service::execute::{analyze_schema, build_physical_plan};
use sail_plan_service::explain::explain_plan;

static FUNCTION_PRIMITIVES: OnceLock<Arc<FunctionPrimitiveRegistry>> = OnceLock::new();

/// Returns the process-wide immutable registry of built-in function primitives.
pub fn global_function_primitives() -> Arc<FunctionPrimitiveRegistry> {
    Arc::clone(
        FUNCTION_PRIMITIVES.get_or_init(|| Arc::new(FunctionPrimitiveRegistry::with_builtins())),
    )
}

/// Unified planner handle installed on a session when `AppConfig.planner` is `Unified`.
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

    pub fn kernels_for_config(&self, config: &ServicePlanConfig) -> Arc<dyn FunctionKernels> {
        if !config.map_key_dedup_policy_last_win
            && config.legacy_size_of_null
            && config.json_generator_ignore_null_fields
            && !config.legacy_allow_parameterless_count
        {
            return self.kernels();
        }
        Arc::new(self.kernels.with_session_options(
            config.map_key_dedup_policy_last_win,
            config.legacy_size_of_null,
            config.json_generator_ignore_null_fields,
            config.legacy_allow_parameterless_count,
        ))
    }

    pub fn is_driver_local_command_plan(plan: &Arc<dyn ExecutionPlan>) -> bool {
        sail_plan_service::execute::is_driver_local_command_plan(plan)
    }

    pub async fn build_physical_plan(
        &self,
        context: &SessionContext,
        plan: &spec::Plan,
    ) -> PlanServiceResult<Arc<dyn ExecutionPlan>> {
        let configuration = ServicePlanConfig::from_session(context);
        self.build_physical_plan_with_config(context, &configuration, plan)
            .await
    }

    pub async fn build_physical_plan_with_config(
        &self,
        context: &SessionContext,
        configuration: &ServicePlanConfig,
        plan: &spec::Plan,
    ) -> PlanServiceResult<Arc<dyn ExecutionPlan>> {
        build_physical_plan(
            context,
            configuration,
            self.kernels_for_config(configuration),
            plan,
        )
        .await
    }

    pub async fn analyze_schema(
        &self,
        context: &SessionContext,
        plan: &spec::Plan,
    ) -> PlanServiceResult<SchemaRef> {
        let configuration = ServicePlanConfig::from_session(context);
        self.analyze_schema_with_config(context, &configuration, plan)
            .await
    }

    pub async fn analyze_schema_with_config(
        &self,
        context: &SessionContext,
        configuration: &ServicePlanConfig,
        plan: &spec::Plan,
    ) -> PlanServiceResult<SchemaRef> {
        analyze_schema(
            context,
            configuration,
            self.kernels_for_config(configuration),
            plan,
        )
        .await
    }

    pub async fn explain(
        &self,
        context: &SessionContext,
        plan: &spec::Plan,
        mode: spec::ExplainMode,
    ) -> PlanServiceResult<String> {
        let configuration = ServicePlanConfig::from_session(context);
        self.explain_with_config(context, &configuration, plan, mode)
            .await
    }

    pub async fn explain_with_config(
        &self,
        context: &SessionContext,
        configuration: &ServicePlanConfig,
        plan: &spec::Plan,
        mode: spec::ExplainMode,
    ) -> PlanServiceResult<String> {
        explain_plan(
            context,
            configuration,
            self.kernels_for_config(configuration),
            plan,
            mode,
        )
        .await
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
