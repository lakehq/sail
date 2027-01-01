// SPDX-License-Identifier: Apache-2.0

mod catalog;
mod frontend;
mod handles;

use std::sync::Arc;

use datafusion::prelude::SessionContext;
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_data_source::listing::ListingPhysicalPlanner;
use sail_plan_backend::registry::{FunctionKernels, ResourceRegistry};
use sail_plan_core::graph::PlanContext;

use crate::compile::ExplainObservations;
use crate::config::{ServicePlanConfig, current_timestamp_microseconds, next_operation_id};
use crate::error::{PlanServiceError, PlanServiceResult};
pub use crate::operation::catalog::CatalogLookupState;
pub use crate::operation::frontend::SqlFrontend;
pub(crate) use crate::operation::frontend::parse_multipart_identifier;
pub use crate::operation::handles::{
    CatalogScopeHandle, DiscoveredFunctionHandle, DiscoveredFunctionTarget, ExtensionHandle,
    FunctionRegistrationHandle, HostExtension, HostFunctionRegistration, HostInlineUdf,
    HostLocalRelation, HostTableUdf, HostUdfKind, InlineUdfHandle, LocalRelationHandle,
};
pub(crate) use crate::operation::handles::{
    PendingTempViewCapture, StoredUnifiedView, WriteTargetHandle,
};

/// Host-side planning operation owning the captured `EvaluationContext`, operation-scoped
/// `ResourceRegistry`, catalog lookup state, function kernels, and optional `SqlFrontend` for
/// one request.
pub struct PlanningOperation {
    pub context: SessionContext,
    pub config: ServicePlanConfig,
    pub eval_context: EvaluationContext,
    pub kernels: Arc<dyn FunctionKernels>,
    pub registry: ResourceRegistry,
    pub catalog_state: CatalogLookupState,
    pub sql_frontend: Option<Arc<dyn SqlFrontend>>,
    pub listing_planner: Arc<ListingPhysicalPlanner>,
    pub(crate) pending_explain_observations: Option<ExplainObservations>,
}

impl PlanningOperation {
    /// Creates a new top-level planning operation, capturing one evaluation snapshot before any
    /// translation or analysis runs.
    pub fn new(
        context: &SessionContext,
        config: &ServicePlanConfig,
        kernels: Arc<dyn FunctionKernels>,
    ) -> Self {
        let eval_context = EvaluationContext::capture(context, config);
        let mut pinned_config = config.clone();
        pinned_config.operation_timestamp_microseconds =
            Some(eval_context.operation_timestamp_microseconds);
        let operation_id = eval_context.operation_id;
        Self {
            context: context.clone(),
            config: pinned_config,
            eval_context,
            kernels,
            registry: ResourceRegistry::for_operation(operation_id),
            catalog_state: CatalogLookupState::new(),
            sql_frontend: None,
            listing_planner: Arc::new(ListingPhysicalPlanner::default()),
            pending_explain_observations: None,
        }
    }

    /// Attaches an optional SQL frontend for resolving persisted SQL strings stored in catalog
    /// metadata (views, defaults, generated columns, CHECK constraints, and SQL predicates).
    pub fn with_sql_frontend(mut self, frontend: Arc<dyn SqlFrontend>) -> Self {
        self.sql_frontend = Some(frontend);
        self
    }

    /// Creates a child planning operation that inherits the parent evaluation snapshot
    /// (timestamp, timezone, catalog, database, user), catalog lookup state, and SQL frontend
    /// while assigning a fresh child operation identity and an isolated provisional resource
    /// registry sharing monotonic bound-function ID allocation.
    pub fn child(&self) -> Self {
        let child_op_id = next_operation_id();
        let mut child_eval = self.eval_context.clone();
        child_eval.operation_id = child_op_id;
        let mut pinned_config = self.config.clone();
        pinned_config.operation_timestamp_microseconds =
            Some(child_eval.operation_timestamp_microseconds);
        Self {
            context: self.context.clone(),
            config: pinned_config,
            eval_context: child_eval,
            kernels: Arc::clone(&self.kernels),
            registry: self.registry.new_child(child_op_id),
            catalog_state: self.catalog_state.clone(),
            sql_frontend: self.sql_frontend.clone(),
            listing_planner: Arc::clone(&self.listing_planner),
            pending_explain_observations: None,
        }
    }

    /// Creates a child planning operation that also inherits already-pinned resources (sources,
    /// local relations, site builders, and bound functions) while assigning a fresh child
    /// operation identity and isolating newly allocated provisional resources from the parent.
    pub fn child_with_pinned_resources(&self) -> Self {
        self.child_with_pinned_resources_for_operation(next_operation_id())
    }

    /// Creates a child planning operation inheriting already-pinned resources and bound to a
    /// specific `operation_id` (used when compiling an extracted subgraph that already carries an
    /// `operation_id` in its `PlanContext`).
    pub fn child_with_pinned_resources_for_operation(&self, operation_id: u64) -> Self {
        let mut child_eval = self.eval_context.clone();
        child_eval.operation_id = operation_id;
        let mut pinned_config = self.config.clone();
        pinned_config.operation_timestamp_microseconds =
            Some(child_eval.operation_timestamp_microseconds);
        Self {
            context: self.context.clone(),
            config: pinned_config,
            eval_context: child_eval,
            kernels: Arc::clone(&self.kernels),
            registry: self.registry.fork_with_pinned_resources(operation_id),
            catalog_state: self.catalog_state.clone(),
            sql_frontend: self.sql_frontend.clone(),
            listing_planner: Arc::clone(&self.listing_planner),
            pending_explain_observations: None,
        }
    }

    /// Creates a planning operation reusing a captured `EvaluationContext`, `CatalogLookupState`,
    /// and optional `SqlFrontend`.
    pub fn with_snapshot(
        context: &SessionContext,
        config: &ServicePlanConfig,
        kernels: Arc<dyn FunctionKernels>,
        eval_context: EvaluationContext,
        catalog_state: CatalogLookupState,
        sql_frontend: Option<Arc<dyn SqlFrontend>>,
    ) -> Self {
        let mut pinned_config = config.clone();
        pinned_config.operation_timestamp_microseconds =
            Some(eval_context.operation_timestamp_microseconds);
        let operation_id = eval_context.operation_id;
        Self {
            context: context.clone(),
            config: pinned_config,
            eval_context,
            kernels,
            registry: ResourceRegistry::for_operation(operation_id),
            catalog_state,
            sql_frontend,
            listing_planner: Arc::new(ListingPhysicalPlanner::default()),
            pending_explain_observations: None,
        }
    }

    /// Returns the attached `SqlFrontend` or an explicit unsupported error when a persisted SQL
    /// string is encountered without a SQL frontend attached.
    pub fn require_sql_frontend(&self) -> PlanServiceResult<&dyn SqlFrontend> {
        self.sql_frontend.as_deref().ok_or_else(|| {
            PlanServiceError::Unsupported(
                "persisted SQL resolution requires a SqlFrontend attached to PlanningOperation"
                    .to_string(),
            )
        })
    }

    pub fn require_sql_frontend_arc(&self) -> PlanServiceResult<Arc<dyn SqlFrontend>> {
        self.sql_frontend.clone().ok_or_else(|| {
            PlanServiceError::Unsupported(
                "persisted SQL resolution requires a SqlFrontend attached to PlanningOperation"
                    .to_string(),
            )
        })
    }

    /// Builds a portable `PlanContext` bound to this operation ID and evaluation snapshot.
    pub fn plan_context(&self) -> PlanContext {
        self.config.plan_context_with(
            self.eval_context.operation_id,
            self.eval_context.operation_timestamp_microseconds,
        )
    }

    /// Retires a speculative scope across both host resources and scoped session catalogs.
    pub fn retire_scope(&mut self, scope_id: u32) {
        self.registry.retire_scope(scope_id);
        self.catalog_state
            .retire_scope(CatalogScopeHandle(scope_id));
    }
}

/// Immutable statement-level evaluation snapshot captured once when a top-level planning
/// operation starts and inherited by all nested views, subqueries, pivots, and write commands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvaluationContext {
    pub operation_id: u64,
    pub operation_timestamp_microseconds: i64,
    pub session_timezone: String,
    pub default_catalog: Option<String>,
    pub default_database: Option<Vec<String>>,
    pub session_user_id: String,
}

impl EvaluationContext {
    /// Captures one consistent evaluation snapshot from `context` and `config`.
    /// Preserves any caller-injected timestamp, including the Unix epoch (`0`).
    pub fn capture(context: &SessionContext, config: &ServicePlanConfig) -> Self {
        let operation_id = next_operation_id();
        let operation_timestamp_microseconds = config
            .operation_timestamp_microseconds
            .unwrap_or_else(current_timestamp_microseconds);
        let (default_catalog, default_database) = context
            .extension::<CatalogManager>()
            .ok()
            .and_then(|manager| {
                let catalog = manager.default_catalog().ok()?.to_string();
                let database: Vec<String> = manager.default_database().ok()?.into();
                Some((Some(catalog), Some(database)))
            })
            .unwrap_or((None, None));
        Self {
            operation_id,
            operation_timestamp_microseconds,
            session_timezone: config.session_timezone.clone(),
            default_catalog,
            default_database,
            session_user_id: config.session_user_id.clone(),
        }
    }

    /// Qualifies `parts` against the captured `(default_catalog, default_database)` snapshot.
    pub fn qualify_object_name(&self, parts: &[String]) -> Option<Vec<String>> {
        match parts.len() {
            0 => None,
            1 => {
                let catalog = self.default_catalog.as_ref()?;
                let database = self.default_database.as_ref()?;
                let mut out = Vec::with_capacity(database.len() + 2);
                out.push(catalog.clone());
                out.extend(database.iter().cloned());
                out.push(parts[0].clone());
                Some(out)
            }
            2 => {
                let catalog = self.default_catalog.as_ref()?;
                Some(vec![catalog.clone(), parts[0].clone(), parts[1].clone()])
            }
            _ => Some(parts.to_vec()),
        }
    }

    /// Returns the captured `ViewResolutionContext` snapshot for persistent views.
    pub fn view_resolution_context(
        &self,
    ) -> Option<sail_common_datafusion::catalog::ViewResolutionContext> {
        Some(sail_common_datafusion::catalog::ViewResolutionContext {
            catalog: self.default_catalog.clone()?,
            namespace: self.default_database.clone()?,
        })
    }
}
