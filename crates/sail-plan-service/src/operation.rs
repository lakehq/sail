// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::prelude::SessionContext;
use sail_catalog::lakehouse::LakehouseResolvedTable;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::CatalogProvider;
use sail_common::spec;
use sail_common_datafusion::catalog::TableStatus;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_plan_backend::registry::{FunctionKernels, ResourceRegistry};
use sail_plan_core::graph::PlanContext;

use crate::config::{ServicePlanConfig, current_timestamp_microseconds, next_operation_id};
use crate::migration::LocalRelationPayload;

/// Immutable statement-level evaluation snapshot captured once when a top-level planning
/// operation starts and inherited by all nested views, subqueries, pivots, and DML commands.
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
}

/// Stable function definition or overload set selected during discovery so a registration change
/// during suspension cannot swap implementations or alter scalar vs aggregate classification
/// before binding.
#[derive(Clone)]
pub enum DiscoveredFunctionTarget {
    Inline(u32),
    Builtin {
        canonical_name: String,
        is_system: bool,
    },
    CatalogUdf {
        raw_name: String,
        udf: Arc<datafusion_expr::ScalarUDF>,
    },
    SessionUdaf {
        raw_name: String,
        udaf: Arc<datafusion_expr::AggregateUDF>,
    },
    SessionUdf {
        raw_name: String,
        udf: Arc<datafusion_expr::ScalarUDF>,
    },
}

/// Portable captured opaque resources bundled with a stored temporary view `PlanGraph` so
/// each import into a future planning operation registers external resources afresh and remaps
/// graph-local payload IDs without collisions.
#[derive(Clone, Default)]
pub struct CapturedViewResources {
    pub local_relations: HashMap<String, LocalRelationPayload>,
    pub inline_udfs: HashMap<u32, spec::CommonInlineUserDefinedFunction>,
    pub extensions: HashMap<u32, spec::QueryNode>,
    pub table_functions: HashMap<u32, spec::ReadUdtf>,
}

impl CapturedViewResources {
    pub fn is_empty(&self) -> bool {
        self.local_relations.is_empty()
            && self.inline_udfs.is_empty()
            && self.extensions.is_empty()
            && self.table_functions.is_empty()
    }
}

/// Reusable portable definition of a temporary or global temporary view backed by `PlanGraph`.
#[derive(Clone)]
pub struct StoredUnifiedView {
    pub graph: Arc<sail_plan_core::graph::PlanGraph>,
    pub resources: CapturedViewResources,
}

/// Operation-scoped catalog lookup cache, scoped creating-session catalog providers, and
/// operation-wide opaque payload registrations.
#[derive(Default, Clone)]
pub struct CatalogLookupState {
    lookup_cache: HashMap<Vec<String>, (TableStatus, Option<LakehouseResolvedTable>)>,
    table_only_cache: HashMap<Vec<String>, (TableStatus, Option<LakehouseResolvedTable>)>,
    session_catalogs: HashMap<String, Arc<dyn CatalogProvider>>,
    session_catalog_scopes: HashMap<u32, HashSet<String>>,
    inline_udfs: HashMap<u32, spec::CommonInlineUserDefinedFunction>,
    next_inline_udf_id: u32,
    discovered_functions: HashMap<u32, DiscoveredFunctionTarget>,
    next_discovered_function_id: u32,
    local_relations: HashMap<String, LocalRelationPayload>,
    next_local_relation_id: u64,
    commands: HashMap<u32, spec::CommandNode>,
    next_command_payload_id: u32,
    extensions: HashMap<u32, spec::QueryNode>,
    next_extension_payload_id: u32,
    table_functions: HashMap<u32, spec::ReadUdtf>,
    next_table_function_payload_id: u32,
    dml_targets: HashMap<u32, Arc<crate::services::dml::ResolvedRowLevelTarget>>,
    dml_evolved_target_schema: Option<(Vec<String>, Arc<arrow_schema::Schema>)>,
}

impl std::fmt::Debug for CatalogLookupState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogLookupState")
            .field("lookup_cache", &self.lookup_cache.len())
            .field("table_only_cache", &self.table_only_cache.len())
            .field("session_catalogs", &self.session_catalogs.len())
            .field("inline_udfs", &self.inline_udfs.len())
            .field("local_relations", &self.local_relations.len())
            .field("commands", &self.commands.len())
            .field("extensions", &self.extensions.len())
            .field("table_functions", &self.table_functions.len())
            .finish()
    }
}

impl CatalogLookupState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get_cached(
        &self,
        key: &[String],
        catalog_tables_only: bool,
    ) -> Option<&(TableStatus, Option<LakehouseResolvedTable>)> {
        if catalog_tables_only {
            self.table_only_cache.get(key)
        } else {
            self.lookup_cache.get(key)
        }
    }

    pub fn insert_cached(
        &mut self,
        key: Vec<String>,
        entry: (TableStatus, Option<LakehouseResolvedTable>),
        catalog_tables_only: bool,
    ) {
        if catalog_tables_only {
            self.table_only_cache.insert(key, entry);
        } else {
            self.lookup_cache.insert(key, entry);
        }
    }

    pub fn register_session_catalog(
        &mut self,
        scope_id: u32,
        catalog_name: String,
        provider: Arc<dyn CatalogProvider>,
    ) {
        self.session_catalogs
            .entry(catalog_name.clone())
            .or_insert(provider);
        self.session_catalog_scopes
            .entry(scope_id)
            .or_default()
            .insert(catalog_name);
    }

    pub fn session_catalog(&self, catalog_name: &str) -> Option<&Arc<dyn CatalogProvider>> {
        self.session_catalogs.get(catalog_name)
    }

    /// Registers an opaque inline user-defined function under a stable operation-wide ID.
    pub fn register_inline_udf(&mut self, udf: spec::CommonInlineUserDefinedFunction) -> u32 {
        let id = self.next_inline_udf_id;
        self.next_inline_udf_id = self.next_inline_udf_id.saturating_add(1);
        self.inline_udfs.insert(id, udf);
        id
    }

    pub fn inline_udf(&self, id: u32) -> Option<&spec::CommonInlineUserDefinedFunction> {
        self.inline_udfs.get(&id)
    }

    /// Pins a discovered function target under a stable operation-wide handle for later binding.
    pub fn register_discovered_function(&mut self, target: DiscoveredFunctionTarget) -> u32 {
        let id = self.next_discovered_function_id;
        self.next_discovered_function_id = self.next_discovered_function_id.saturating_add(1);
        self.discovered_functions.insert(id, target);
        id
    }

    pub fn discovered_function(&self, id: u32) -> Option<&DiscoveredFunctionTarget> {
        self.discovered_functions.get(&id)
    }

    /// Registers an inline Arrow IPC or explicit-schema `LocalRelation` under a unique
    /// operation-wide binding key so nested views never collide.
    pub fn register_local_relation(
        &mut self,
        operation_id: u64,
        payload: LocalRelationPayload,
    ) -> String {
        let id = self.next_local_relation_id;
        self.next_local_relation_id = self.next_local_relation_id.saturating_add(1);
        let key = format!("local_relation_{operation_id}_{id}");
        self.local_relations.insert(key.clone(), payload);
        key
    }

    pub fn local_relation(&self, binding_id: &str) -> Option<&LocalRelationPayload> {
        self.local_relations.get(binding_id)
    }

    /// Registers an opaque command node payload under a stable operation-wide ID.
    pub fn register_command_payload(&mut self, node: spec::CommandNode) -> u32 {
        let id = self.next_command_payload_id;
        self.next_command_payload_id = self.next_command_payload_id.saturating_add(1);
        self.commands.insert(id, node);
        id
    }

    pub fn command_payload(&self, id: u32) -> Option<&spec::CommandNode> {
        self.commands.get(&id)
    }

    /// Registers an opaque relation extension payload under a stable operation-wide ID.
    pub fn register_extension_payload(&mut self, node: spec::QueryNode) -> u32 {
        let id = self.next_extension_payload_id;
        self.next_extension_payload_id = self.next_extension_payload_id.saturating_add(1);
        self.extensions.insert(id, node);
        id
    }

    pub fn extension_payload(&self, id: u32) -> Option<&spec::QueryNode> {
        self.extensions.get(&id)
    }

    /// Registers an opaque table function payload under a stable operation-wide ID.
    pub fn register_table_function_payload(&mut self, udtf: spec::ReadUdtf) -> u32 {
        let id = self.next_table_function_payload_id;
        self.next_table_function_payload_id = self.next_table_function_payload_id.saturating_add(1);
        self.table_functions.insert(id, udtf);
        id
    }

    pub fn table_function_payload(&self, id: u32) -> Option<&spec::ReadUdtf> {
        self.table_functions.get(&id)
    }

    /// Exports portable captured resource payloads referenced by a translated view `PlanGraph`
    /// so the view can be stored and imported afresh into future operations without ID collisions.
    pub fn export_captured_resources(&self) -> CapturedViewResources {
        CapturedViewResources {
            local_relations: self.local_relations.clone(),
            inline_udfs: self.inline_udfs.clone(),
            extensions: self.extensions.clone(),
            table_functions: self.table_functions.clone(),
        }
    }

    /// Registers `resources` afresh into this operation and remaps all graph-local opaque
    /// resource references (`LocalRelation`, inline UDFs, extensions, and table functions) inside
    /// `graph` so repeated or nested view imports never collide on local IDs.
    pub fn import_captured_resources_into_graph(
        &mut self,
        operation_id: u64,
        resources: &CapturedViewResources,
        graph: &mut sail_plan_core::graph::PlanGraph,
    ) -> crate::error::PlanServiceResult<()> {
        if resources.is_empty() {
            return Ok(());
        }
        let mut local_rel_map: HashMap<String, String> =
            HashMap::with_capacity(resources.local_relations.len());
        for (old_key, payload) in &resources.local_relations {
            let new_key = self.register_local_relation(operation_id, payload.clone());
            local_rel_map.insert(old_key.clone(), new_key);
        }
        let mut inline_udf_map: HashMap<u32, u32> =
            HashMap::with_capacity(resources.inline_udfs.len());
        for (&old_id, udf) in &resources.inline_udfs {
            let new_id = self.register_inline_udf(udf.clone());
            inline_udf_map.insert(old_id, new_id);
        }
        let mut ext_map: HashMap<u32, u32> = HashMap::with_capacity(resources.extensions.len());
        for (&old_id, node) in &resources.extensions {
            let new_id = self.register_extension_payload(node.clone());
            ext_map.insert(old_id, new_id);
        }
        let mut tf_map: HashMap<u32, u32> = HashMap::with_capacity(resources.table_functions.len());
        for (&old_id, udtf) in &resources.table_functions {
            let new_id = self.register_table_function_payload(udtf.clone());
            tf_map.insert(old_id, new_id);
        }

        let rel_count = graph.relations().len();
        for idx in 0..rel_count {
            let rel_id = sail_plan_core::graph::RelationId(idx as u32);
            let new_binding_sym = match graph.relation(rel_id).map(|r| &r.kind) {
                Some(sail_plan_core::graph::RelationKind::LocalRelation(local)) => graph
                    .symbols()
                    .get(local.binding_id)
                    .and_then(|old| local_rel_map.get(old))
                    .cloned(),
                _ => None,
            };
            if let Some(new_key) = new_binding_sym {
                let sym = graph
                    .intern_symbol(&new_key)
                    .map_err(sail_plan_backend::error::PlanBackendError::from)?;
                if let Some(rel) = graph.relation_mut(rel_id)
                    && let sail_plan_core::graph::RelationKind::LocalRelation(ref mut local) =
                        rel.kind
                {
                    local.binding_id = sym;
                }
                continue;
            }
            if let Some(rel) = graph.relation_mut(rel_id) {
                match &mut rel.kind {
                    sail_plan_core::graph::RelationKind::Extension(ext) => {
                        if let Some(&mapped) = ext_map.get(&ext.payload_id) {
                            ext.payload_id = mapped;
                        }
                    }
                    sail_plan_core::graph::RelationKind::Scan(scan) => {
                        if let sail_plan_core::graph::Deferred::Pending(
                            sail_plan_core::graph::SourceSyntax::TableFunction {
                                payload_id: Some(ref mut pid),
                                ..
                            },
                        ) = scan.source
                            && let Some(&mapped) = tf_map.get(pid)
                        {
                            *pid = mapped;
                        }
                    }
                    _ => {}
                }
            }
        }

        if !inline_udf_map.is_empty() {
            let expr_count = graph.expressions().len();
            for idx in 0..expr_count {
                let expr_id = sail_plan_core::graph::ExpressionId(idx as u32);
                if let Some(expr) = graph.expression_mut(expr_id)
                    && let sail_plan_core::graph::ExpressionKind::FunctionCall(ref mut call) =
                        expr.kind
                    && let sail_plan_core::graph::Deferred::Pending(ref mut syntax) = call.function
                    && let Some(ref mut inline_id) = syntax.inline_id
                    && let Some(&mapped) = inline_udf_map.get(inline_id)
                {
                    *inline_id = mapped;
                }
            }
        }
        Ok(())
    }

    /// Pins resolved row-level target metadata for a native DML command site within this operation.
    pub(crate) fn pin_dml_target(
        &mut self,
        site: u32,
        target: Arc<crate::services::dml::ResolvedRowLevelTarget>,
    ) {
        self.dml_targets.insert(site, target);
    }

    pub(crate) fn dml_target(
        &self,
        site: u32,
    ) -> Option<&Arc<crate::services::dml::ResolvedRowLevelTarget>> {
        self.dml_targets.get(&site)
    }

    pub(crate) fn pin_dml_evolved_target_schema(
        &mut self,
        table_parts: Vec<String>,
        schema: Arc<arrow_schema::Schema>,
    ) {
        self.dml_evolved_target_schema = Some((table_parts, schema));
    }

    pub(crate) fn take_dml_evolved_target_schema(
        &mut self,
        name: &[String],
    ) -> Option<Arc<arrow_schema::Schema>> {
        if let Some((ref parts, _)) = self.dml_evolved_target_schema
            && parts.len() == name.len()
            && parts
                .iter()
                .zip(name.iter())
                .all(|(a, b)| a.eq_ignore_ascii_case(b))
        {
            return self.dml_evolved_target_schema.take().map(|(_, s)| s);
        }
        None
    }

    pub fn retire_scope(&mut self, scope_id: u32) {
        let Some(removed) = self.session_catalog_scopes.remove(&scope_id) else {
            return;
        };
        for name in removed {
            let still_used = self
                .session_catalog_scopes
                .values()
                .any(|names| names.contains(&name));
            if !still_used {
                self.session_catalogs.remove(&name);
            }
        }
    }
}

/// Host-side planning operation owning the captured `EvaluationContext`, operation-scoped
/// `ResourceRegistry`, catalog lookup state, and function kernels for one request.
pub struct PlanningOperation {
    pub context: SessionContext,
    pub config: ServicePlanConfig,
    pub eval_context: EvaluationContext,
    pub kernels: Arc<dyn FunctionKernels>,
    pub registry: ResourceRegistry,
    pub catalog_state: CatalogLookupState,
}

impl PlanningOperation {
    /// Creates a new top-level planning operation, capturing one evaluation snapshot before any
    /// write qualification, default substitution, pivot processing, or translation runs.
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
        }
    }

    /// Creates a child planning operation that inherits the parent evaluation snapshot and
    /// catalog lookup state while isolating its own provisional resource registry.
    pub fn child(&self) -> Self {
        Self::with_snapshot(
            &self.context,
            &self.config,
            Arc::clone(&self.kernels),
            self.eval_context.clone(),
            self.catalog_state.clone(),
        )
    }

    /// Creates a child planning operation that also inherits already-pinned resources (sources,
    /// local relations, site builders, and bound functions) while isolating newly allocated
    /// provisional resources from the parent operation.
    pub fn child_with_pinned_resources(&self) -> Self {
        let mut child = self.child();
        child.registry = self.registry.clone();
        child
    }

    /// Creates a planning operation reusing a captured `EvaluationContext` and `CatalogLookupState`.
    pub fn with_snapshot(
        context: &SessionContext,
        config: &ServicePlanConfig,
        kernels: Arc<dyn FunctionKernels>,
        eval_context: EvaluationContext,
        catalog_state: CatalogLookupState,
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
        }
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
        self.catalog_state.retire_scope(scope_id);
    }
}
