// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::prelude::SessionContext;
use sail_catalog::lakehouse::LakehouseResolvedTable;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::CatalogProvider;
use sail_common::udf::PySparkUdfType;
use sail_common_datafusion::catalog::TableStatus;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_plan_backend::registry::{FunctionKernels, ResourceRegistry};
use sail_plan_core::graph::{ExpressionFragment, PlanContext, PlanGraph, SiteId};

use crate::config::{ServicePlanConfig, current_timestamp_microseconds, next_operation_id};
use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};

/// Typed handle identifying an inline user-defined function registered in one operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InlineUdfHandle(pub u32);

/// Typed handle identifying a discovered function target pinned in one operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DiscoveredFunctionHandle(pub u32);

/// Typed handle identifying an inline Arrow IPC or explicit-schema local relation in one operation.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LocalRelationHandle(pub String);

/// Typed handle identifying a host relation extension registered in one operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ExtensionHandle(pub u32);

/// Typed handle identifying a function or table-function registration payload in one operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FunctionRegistrationHandle(pub u32);

/// Typed handle identifying a resolved write target pinned for one command site.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WriteTargetHandle(pub u32);

/// Typed handle identifying a speculative planning scope for session catalog registrations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CatalogScopeHandle(pub u32);

/// Minimal host-owned representation of an inline Arrow IPC or explicit-schema local relation.
#[derive(Debug, Clone)]
pub struct HostLocalRelation {
    pub data: Option<Vec<u8>>,
    pub schema: Option<Arc<arrow_schema::Schema>>,
}

/// Minimal host-owned implementation payload of an inline or registered scalar/aggregate UDF.
#[derive(Debug, Clone)]
pub enum HostUdfKind {
    Python {
        output_type: arrow_schema::DataType,
        eval_type: PySparkUdfType,
        command: Vec<u8>,
        python_version: String,
    },
    Unsupported {
        description: String,
    },
}

/// Minimal host-owned definition of an inline or registered scalar/aggregate UDF.
#[derive(Debug, Clone)]
pub struct HostInlineUdf {
    pub function_name: String,
    pub deterministic: bool,
    pub is_distinct: bool,
    pub kind: HostUdfKind,
}

/// Minimal host-owned definition of an inline or registered Python table function (UDTF).
#[derive(Debug, Clone)]
pub struct HostTableUdf {
    pub function_name: String,
    pub deterministic: bool,
    pub return_type: Option<arrow_schema::DataType>,
    pub eval_type: PySparkUdfType,
    pub command: Vec<u8>,
    pub python_version: String,
    /// Single multi-root portable expression fragment holding all argument expressions without
    /// duplicating shared subexpressions across arguments.
    pub arguments: Option<Box<ExpressionFragment>>,
    /// Optional named-argument keys aligned positionally with `arguments.roots`.
    pub argument_names: Vec<Option<String>>,
}

/// Minimal host-owned payload for `CatalogCommand::RegisterFunction` and
/// `CatalogCommand::RegisterTableFunction`.
#[derive(Debug, Clone)]
pub enum HostFunctionRegistration {
    Scalar(HostInlineUdf),
    Table(HostTableUdf),
}

/// Minimal host-owned payload for opaque relation extensions.
#[derive(Debug, Clone)]
pub enum HostExtension {
    CachedRemoteRelation { relation_id: String },
    InlineUdtf(HostTableUdf),
    MapPartitions { udf: HostInlineUdf },
    Unsupported { kind: String },
}

/// Optional host-supplied SQL frontend used when resolving persisted SQL strings stored in
/// catalog metadata or table properties (such as catalog views, column defaults, generated
/// columns, Delta CHECK constraints, and SQL predicate strings in options or procedures).
///
/// Native callers operating directly on portable `PlanGraph` inputs without persisted SQL strings
/// require no SQL frontend or Sail spec dependency.
pub trait SqlFrontend: Send + Sync {
    /// Parses and translates a SQL query string into a portable `PlanGraph`.
    fn translate_sql_query(
        &self,
        sql: &str,
        plan_context: PlanContext,
        catalog_state: &mut CatalogLookupState,
    ) -> PlanServiceResult<(PlanGraph, OriginMap)>;

    /// Parses and translates a standalone SQL expression string into a portable
    /// `ExpressionFragment`.
    fn translate_sql_expr(
        &self,
        sql: &str,
        plan_context: PlanContext,
        catalog_state: &mut CatalogLookupState,
    ) -> PlanServiceResult<ExpressionFragment>;

    /// Parses and translates a `REPLACE ON` SQL expression string into a portable
    /// `ExpressionFragment`. Defaults to `translate_sql_expr`.
    fn translate_replace_on_expr(
        &self,
        sql: &str,
        plan_context: PlanContext,
        catalog_state: &mut CatalogLookupState,
    ) -> PlanServiceResult<ExpressionFragment> {
        self.translate_sql_expr(sql, plan_context, catalog_state)
    }
}

/// Parses a Spark SQL multipart identifier (such as `cat.db.tbl` or `` `a.b`.`c` ``) without
/// depending on Sail spec or SQL analyzer crates.
pub fn parse_multipart_identifier(input: &str) -> PlanServiceResult<Vec<String>> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(PlanServiceError::InvalidInput(
            "identifier must not be empty".to_string(),
        ));
    }
    let mut parts = Vec::new();
    let mut chars = trimmed.chars().peekable();
    loop {
        while matches!(chars.peek(), Some(c) if c.is_whitespace()) {
            chars.next();
        }
        let Some(&ch) = chars.peek() else {
            return Err(PlanServiceError::InvalidInput(format!(
                "invalid multipart identifier: {input}"
            )));
        };
        if ch == '`' {
            chars.next();
            let mut ident = String::new();
            let mut closed = false;
            while let Some(c) = chars.next() {
                if c == '`' {
                    if chars.peek() == Some(&'`') {
                        chars.next();
                        ident.push('`');
                    } else {
                        closed = true;
                        break;
                    }
                } else {
                    ident.push(c);
                }
            }
            if !closed {
                return Err(PlanServiceError::InvalidInput(format!(
                    "unterminated backtick identifier: {input}"
                )));
            }
            parts.push(ident);
        } else {
            let mut ident = String::new();
            while let Some(&c) = chars.peek() {
                if c == '.' || c.is_whitespace() {
                    break;
                }
                ident.push(c);
                chars.next();
            }
            if ident.is_empty() {
                return Err(PlanServiceError::InvalidInput(format!(
                    "expected identifier in: {input}"
                )));
            }
            parts.push(ident);
        }
        while matches!(chars.peek(), Some(c) if c.is_whitespace()) {
            chars.next();
        }
        match chars.peek() {
            Some('.') => {
                chars.next();
            }
            None => break,
            Some(_) => {
                return Err(PlanServiceError::InvalidInput(format!(
                    "unexpected trailing tokens in identifier: {input}"
                )));
            }
        }
    }
    Ok(parts)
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
}

/// Stable function definition or overload set selected during discovery so a registration change
/// during suspension cannot swap implementations or alter scalar vs aggregate classification
/// before binding.
#[derive(Clone)]
pub enum DiscoveredFunctionTarget {
    Inline(InlineUdfHandle),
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

/// Portable captured host-owned resources bundled with a stored temporary view `PlanGraph` so
/// each import into a future planning operation registers external resources afresh and remaps
/// graph-local handles without collisions.
#[derive(Clone, Default)]
pub struct CapturedViewResources {
    pub local_relations: HashMap<LocalRelationHandle, HostLocalRelation>,
    pub inline_udfs: HashMap<InlineUdfHandle, HostInlineUdf>,
    pub extensions: HashMap<ExtensionHandle, HostExtension>,
}

impl CapturedViewResources {
    pub fn is_empty(&self) -> bool {
        self.local_relations.is_empty() && self.inline_udfs.is_empty() && self.extensions.is_empty()
    }
}

/// Reusable portable definition of a temporary or global temporary view backed by `PlanGraph`.
#[derive(Clone)]
pub struct StoredUnifiedView {
    pub graph: Arc<PlanGraph>,
    pub resources: CapturedViewResources,
    pub origins: OriginMap,
}

/// Captured raw temporary view definition gathered during source resolution before the view
/// query relation is analyzed, consumed when finalizing the `CreateTempViewBuilder`.
#[derive(Clone)]
pub(crate) struct PendingTempViewCapture {
    pub stored_view: StoredUnifiedView,
    pub captured_sources: Vec<sail_common_datafusion::catalog::UnifiedViewCapturedSource>,
    pub source: Option<sail_common_datafusion::catalog::TemporaryViewSource>,
}

/// Operation-scoped catalog lookup cache, scoped creating-session catalog providers, and
/// typed host-owned resource registrations.
#[derive(Default, Clone)]
pub struct CatalogLookupState {
    lookup_cache: HashMap<Vec<String>, (TableStatus, Option<LakehouseResolvedTable>)>,
    table_only_cache: HashMap<Vec<String>, (TableStatus, Option<LakehouseResolvedTable>)>,
    session_catalogs: HashMap<String, Arc<dyn CatalogProvider>>,
    session_catalog_scopes: HashMap<CatalogScopeHandle, HashSet<String>>,
    inline_udfs: HashMap<InlineUdfHandle, HostInlineUdf>,
    next_inline_udf_id: u32,
    discovered_functions: HashMap<DiscoveredFunctionHandle, DiscoveredFunctionTarget>,
    next_discovered_function_id: u32,
    local_relations: HashMap<LocalRelationHandle, HostLocalRelation>,
    next_local_relation_id: u64,
    extensions: HashMap<ExtensionHandle, HostExtension>,
    next_extension_id: u32,
    function_registrations: HashMap<FunctionRegistrationHandle, HostFunctionRegistration>,
    next_function_registration_id: u32,
    write_targets:
        HashMap<WriteTargetHandle, Arc<crate::services::command::write::ResolvedWriteTarget>>,
    pending_temp_views: HashMap<SiteId, PendingTempViewCapture>,
    command_source_aliases: HashMap<SiteId, Option<String>>,
    pre_analyzed_writes:
        HashMap<SiteId, Arc<crate::services::command::write::PreAnalyzedWriteMetadata>>,
}

impl std::fmt::Debug for CatalogLookupState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogLookupState")
            .field("lookup_cache", &self.lookup_cache.len())
            .field("table_only_cache", &self.table_only_cache.len())
            .field("session_catalogs", &self.session_catalogs.len())
            .field("inline_udfs", &self.inline_udfs.len())
            .field("local_relations", &self.local_relations.len())
            .field("extensions", &self.extensions.len())
            .field("function_registrations", &self.function_registrations.len())
            .finish()
    }
}

impl CatalogLookupState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert_command_source_alias(&mut self, site_id: SiteId, alias: Option<String>) {
        self.command_source_aliases.insert(site_id, alias);
    }

    pub fn command_source_alias(&self, site_id: SiteId) -> Option<String> {
        self.command_source_aliases.get(&site_id).cloned().flatten()
    }

    pub(crate) fn pin_pre_analyzed_write(
        &mut self,
        site_id: SiteId,
        data: Arc<crate::services::command::write::PreAnalyzedWriteMetadata>,
    ) {
        self.pre_analyzed_writes.insert(site_id, data);
    }

    pub(crate) fn pre_analyzed_write(
        &self,
        site_id: SiteId,
    ) -> Option<Arc<crate::services::command::write::PreAnalyzedWriteMetadata>> {
        self.pre_analyzed_writes.get(&site_id).cloned()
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
        scope_id: CatalogScopeHandle,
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

    /// Registers a minimal host-owned inline UDF definition under a typed operation-wide handle.
    pub fn register_inline_udf(
        &mut self,
        udf: HostInlineUdf,
    ) -> PlanServiceResult<InlineUdfHandle> {
        let next = self.next_inline_udf_id.checked_add(1).ok_or_else(|| {
            PlanServiceError::InvalidInput("inline UDF handle space exhausted".to_string())
        })?;
        let handle = InlineUdfHandle(self.next_inline_udf_id);
        self.next_inline_udf_id = next;
        self.inline_udfs.insert(handle, udf);
        Ok(handle)
    }

    pub fn inline_udf(&self, handle: InlineUdfHandle) -> Option<&HostInlineUdf> {
        self.inline_udfs.get(&handle)
    }

    /// Pins a discovered function target under a typed operation-wide handle for later binding.
    pub fn register_discovered_function(
        &mut self,
        target: DiscoveredFunctionTarget,
    ) -> PlanServiceResult<DiscoveredFunctionHandle> {
        let next = self
            .next_discovered_function_id
            .checked_add(1)
            .ok_or_else(|| {
                PlanServiceError::InvalidInput(
                    "discovered function handle space exhausted".to_string(),
                )
            })?;
        let handle = DiscoveredFunctionHandle(self.next_discovered_function_id);
        self.next_discovered_function_id = next;
        self.discovered_functions.insert(handle, target);
        Ok(handle)
    }

    pub fn discovered_function(
        &self,
        handle: DiscoveredFunctionHandle,
    ) -> Option<&DiscoveredFunctionTarget> {
        self.discovered_functions.get(&handle)
    }

    /// Registers an inline Arrow IPC or explicit-schema `LocalRelation` under a unique
    /// operation-wide typed handle so nested views never collide.
    pub fn register_local_relation(
        &mut self,
        operation_id: u64,
        payload: HostLocalRelation,
    ) -> PlanServiceResult<LocalRelationHandle> {
        let next = self.next_local_relation_id.checked_add(1).ok_or_else(|| {
            PlanServiceError::InvalidInput("local relation handle space exhausted".to_string())
        })?;
        let id = self.next_local_relation_id;
        self.next_local_relation_id = next;
        let handle = LocalRelationHandle(format!("local_relation_{operation_id}_{id}"));
        self.local_relations.insert(handle.clone(), payload);
        Ok(handle)
    }

    pub fn local_relation(&self, binding_id: &str) -> Option<&HostLocalRelation> {
        self.local_relations
            .get(&LocalRelationHandle(binding_id.to_string()))
    }

    /// Registers a minimal host-owned relation extension under a typed operation-wide handle.
    pub fn register_extension(&mut self, ext: HostExtension) -> PlanServiceResult<ExtensionHandle> {
        let next = self.next_extension_id.checked_add(1).ok_or_else(|| {
            PlanServiceError::InvalidInput("extension handle space exhausted".to_string())
        })?;
        let handle = ExtensionHandle(self.next_extension_id);
        self.next_extension_id = next;
        self.extensions.insert(handle, ext);
        Ok(handle)
    }

    pub fn extension(&self, handle: ExtensionHandle) -> Option<&HostExtension> {
        self.extensions.get(&handle)
    }

    /// Registers a function or table-function registration definition under a typed handle.
    pub fn register_function_registration(
        &mut self,
        reg: HostFunctionRegistration,
    ) -> PlanServiceResult<FunctionRegistrationHandle> {
        let next = self
            .next_function_registration_id
            .checked_add(1)
            .ok_or_else(|| {
                PlanServiceError::InvalidInput(
                    "function registration handle space exhausted".to_string(),
                )
            })?;
        let handle = FunctionRegistrationHandle(self.next_function_registration_id);
        self.next_function_registration_id = next;
        self.function_registrations.insert(handle, reg);
        Ok(handle)
    }

    pub fn set_handle_counters_for_test(
        &mut self,
        inline_udf: u32,
        discovered_function: u32,
        local_relation: u64,
        extension: u32,
        function_registration: u32,
    ) {
        self.next_inline_udf_id = inline_udf;
        self.next_discovered_function_id = discovered_function;
        self.next_local_relation_id = local_relation;
        self.next_extension_id = extension;
        self.next_function_registration_id = function_registration;
    }

    pub fn function_registration(
        &self,
        handle: FunctionRegistrationHandle,
    ) -> Option<&HostFunctionRegistration> {
        self.function_registrations.get(&handle)
    }

    /// Exports only the captured host-owned resources reachable from `graph` so a stored view
    /// carries minimal, portable resources without unused handles.
    pub fn export_captured_resources_for_graph(&self, graph: &PlanGraph) -> CapturedViewResources {
        let mut captured = CapturedViewResources::default();
        let reachable_rels = graph.reachable_relations();
        for (idx, rel) in graph.relations().iter().enumerate() {
            if idx >= reachable_rels.len() || !reachable_rels[idx] {
                continue;
            }
            match &rel.kind {
                sail_plan_core::graph::RelationKind::LocalRelation(local) => {
                    if let Some(key) = graph.symbols().get(local.binding_id) {
                        let handle = LocalRelationHandle(key.to_string());
                        if let Some(payload) = self.local_relations.get(&handle) {
                            captured.local_relations.insert(handle, payload.clone());
                        }
                    }
                }
                sail_plan_core::graph::RelationKind::Extension(ext) => {
                    let handle = ExtensionHandle(ext.payload_id);
                    if let Some(payload) = self.extensions.get(&handle) {
                        captured.extensions.insert(handle, payload.clone());
                        if let HostExtension::InlineUdtf(udtf) = payload
                            && let Some(fragment) = &udtf.arguments
                        {
                            for expr in &fragment.expressions {
                                if let sail_plan_core::graph::ExpressionKind::FunctionCall(call) =
                                    &expr.kind
                                    && let sail_plan_core::graph::Deferred::Pending(syntax) =
                                        &call.function
                                    && let Some(inline_id) = syntax.inline_id
                                {
                                    let udf_handle = InlineUdfHandle(inline_id);
                                    if let Some(udf) = self.inline_udfs.get(&udf_handle) {
                                        captured.inline_udfs.insert(udf_handle, udf.clone());
                                    }
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        let reachable_exprs = graph.reachable_expressions();
        for (idx, expr) in graph.expressions().iter().enumerate() {
            if idx >= reachable_exprs.len() || !reachable_exprs[idx] {
                continue;
            }
            if let sail_plan_core::graph::ExpressionKind::FunctionCall(call) = &expr.kind
                && let sail_plan_core::graph::Deferred::Pending(syntax) = &call.function
                && let Some(inline_id) = syntax.inline_id
            {
                let handle = InlineUdfHandle(inline_id);
                if let Some(udf) = self.inline_udfs.get(&handle) {
                    captured.inline_udfs.insert(handle, udf.clone());
                }
            }
        }
        captured
    }

    /// Exports all captured host-owned resources in this lookup state.
    pub fn export_captured_resources(&self) -> CapturedViewResources {
        CapturedViewResources {
            local_relations: self.local_relations.clone(),
            inline_udfs: self.inline_udfs.clone(),
            extensions: self.extensions.clone(),
        }
    }

    /// Registers `resources` afresh into this operation and remaps all graph-local resource
    /// handles (`LocalRelation`, inline UDFs, and extensions) inside `graph` so repeated or
    /// nested view imports never collide on local IDs.
    pub fn import_captured_resources_into_graph(
        &mut self,
        operation_id: u64,
        resources: &CapturedViewResources,
        graph: &mut PlanGraph,
    ) -> PlanServiceResult<()> {
        if resources.is_empty() {
            return Ok(());
        }
        let mut local_rel_map: HashMap<String, String> =
            HashMap::with_capacity(resources.local_relations.len());
        for (old_handle, payload) in &resources.local_relations {
            let new_handle = self.register_local_relation(operation_id, payload.clone())?;
            local_rel_map.insert(old_handle.0.clone(), new_handle.0);
        }
        let mut inline_udf_map: HashMap<u32, u32> =
            HashMap::with_capacity(resources.inline_udfs.len());
        for (&old_handle, udf) in &resources.inline_udfs {
            let new_handle = self.register_inline_udf(udf.clone())?;
            inline_udf_map.insert(old_handle.0, new_handle.0);
        }
        let mut ext_map: HashMap<u32, u32> = HashMap::with_capacity(resources.extensions.len());
        for (&old_handle, ext) in &resources.extensions {
            let mut ext_cloned = ext.clone();
            if let HostExtension::InlineUdtf(ref mut udtf) = ext_cloned
                && !inline_udf_map.is_empty()
                && let Some(fragment) = &mut udtf.arguments
            {
                for expr in &mut fragment.expressions {
                    if let sail_plan_core::graph::ExpressionKind::FunctionCall(ref mut call) =
                        expr.kind
                        && let sail_plan_core::graph::Deferred::Pending(ref mut syntax) =
                            call.function
                        && let Some(ref mut inline_id) = syntax.inline_id
                        && let Some(&mapped) = inline_udf_map.get(inline_id)
                    {
                        *inline_id = mapped;
                    }
                }
            }
            let new_handle = self.register_extension(ext_cloned)?;
            ext_map.insert(old_handle.0, new_handle.0);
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
            if let Some(rel) = graph.relation_mut(rel_id)
                && let sail_plan_core::graph::RelationKind::Extension(ext) = &mut rel.kind
                && let Some(&mapped) = ext_map.get(&ext.payload_id)
            {
                ext.payload_id = mapped;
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

    /// Pins resolved write target metadata for a command site within this operation.
    pub(crate) fn pin_write_target(
        &mut self,
        site: WriteTargetHandle,
        target: Arc<crate::services::command::write::ResolvedWriteTarget>,
    ) {
        self.write_targets.insert(site, target);
    }

    pub(crate) fn write_target(
        &self,
        site: WriteTargetHandle,
    ) -> Option<&Arc<crate::services::command::write::ResolvedWriteTarget>> {
        self.write_targets.get(&site)
    }

    pub(crate) fn pin_pending_temp_view(&mut self, site: SiteId, capture: PendingTempViewCapture) {
        self.pending_temp_views.insert(site, capture);
    }

    pub(crate) fn pending_temp_view(&self, site: SiteId) -> Option<&PendingTempViewCapture> {
        self.pending_temp_views.get(&site)
    }

    pub fn retire_scope(&mut self, scope_id: CatalogScopeHandle) {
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
    pub(crate) pending_explain_observations: Option<crate::compile::ExplainObservations>,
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
            pending_explain_observations: None,
        }
    }

    /// Creates a child planning operation that also inherits already-pinned resources (sources,
    /// local relations, site builders, and bound functions) while assigning a fresh child
    /// operation identity and isolating newly allocated provisional resources from the parent.
    pub fn child_with_pinned_resources(&self) -> Self {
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
            registry: self.registry.fork_with_pinned_resources(child_op_id),
            catalog_state: self.catalog_state.clone(),
            sql_frontend: self.sql_frontend.clone(),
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
