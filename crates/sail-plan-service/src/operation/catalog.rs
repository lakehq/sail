// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use educe::Educe;
use sail_catalog::lakehouse::LakehouseResolvedTable;
use sail_catalog::provider::CatalogProvider;
use sail_common_datafusion::catalog::TableStatus;
use sail_common_datafusion::datasource::LakeSnapshotPins;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::graph::{
    CommandId, Deferred, ExpressionId, ExpressionKind, PlanGraph, RelationId, RelationKind, SiteId,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::handles::{
    CapturedViewResources, CatalogScopeHandle, DiscoveredFunctionHandle, DiscoveredFunctionTarget,
    ExtensionHandle, FunctionRegistrationHandle, HostExtension, HostFunctionRegistration,
    HostInlineUdf, HostLocalRelation, InlineUdfHandle, LocalRelationHandle, PendingTempViewCapture,
    WriteTargetHandle,
};
use crate::services::command::write::{PreAnalyzedWriteMetadata, ResolvedWriteTarget};

/// Operation-scoped catalog lookup cache, scoped creating-session catalog providers, and
/// typed host-owned resource registrations.
#[derive(Default, Clone, Educe)]
#[educe(Debug)]
pub struct CatalogLookupState {
    lookup_cache: HashMap<Vec<String>, (TableStatus, Option<LakehouseResolvedTable>)>,
    table_only_cache: HashMap<Vec<String>, (TableStatus, Option<LakehouseResolvedTable>)>,
    #[educe(Debug(ignore))]
    session_catalogs: HashMap<String, Arc<dyn CatalogProvider>>,
    session_catalog_scopes: HashMap<CatalogScopeHandle, HashSet<String>>,
    inline_udfs: HashMap<InlineUdfHandle, HostInlineUdf>,
    next_inline_udf_id: u32,
    #[educe(Debug(ignore))]
    discovered_functions: HashMap<DiscoveredFunctionHandle, DiscoveredFunctionTarget>,
    next_discovered_function_id: u32,
    local_relations: HashMap<LocalRelationHandle, HostLocalRelation>,
    next_local_relation_id: u64,
    extensions: HashMap<ExtensionHandle, HostExtension>,
    next_extension_id: u32,
    function_registrations: HashMap<FunctionRegistrationHandle, HostFunctionRegistration>,
    next_function_registration_id: u32,
    #[educe(Debug(ignore))]
    write_targets: HashMap<WriteTargetHandle, Arc<ResolvedWriteTarget>>,
    #[educe(Debug(ignore))]
    pending_temp_views: HashMap<SiteId, PendingTempViewCapture>,
    command_source_aliases: HashMap<SiteId, Option<String>>,
    pre_analyzed_writes: HashMap<SiteId, Arc<PreAnalyzedWriteMetadata>>,
    save_as_table_append_sites: HashSet<SiteId>,
    save_as_table_v1_sites: HashSet<SiteId>,
    cached_show_partitions: HashMap<CommandId, Vec<String>>,
    #[educe(Debug(ignore))]
    cached_insert_targets:
        HashMap<SiteId, crate::services::command::write::insert::CachedWriteTableTarget>,
    creating_persistent_view: Option<String>,
    resolved_persistent_views: HashSet<Vec<String>>,
    #[educe(Debug(ignore))]
    lake_snapshot_pins: Arc<Mutex<Option<Arc<LakeSnapshotPins>>>>,
}

impl CatalogLookupState {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns (initializing if needed) the statement-scoped `LakeSnapshotPins` shared across all
    /// reads and writes in this planning operation and its child operations.
    pub fn lake_snapshot_pins(&self) -> Arc<LakeSnapshotPins> {
        let mut guard = self
            .lake_snapshot_pins
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        Arc::clone(guard.get_or_insert_with(Arc::default))
    }

    /// Returns the statement-scoped `LakeSnapshotPins` if any pinning lake read has already
    /// occurred in this planning operation.
    pub fn existing_lake_snapshot_pins(&self) -> Option<Arc<LakeSnapshotPins>> {
        self.lake_snapshot_pins
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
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

    pub fn function_registration(
        &self,
        handle: FunctionRegistrationHandle,
    ) -> Option<&HostFunctionRegistration> {
        self.function_registrations.get(&handle)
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

    pub fn insert_command_source_alias(&mut self, site_id: SiteId, alias: Option<String>) {
        self.command_source_aliases.insert(site_id, alias);
    }

    pub fn command_source_alias(&self, site_id: SiteId) -> Option<String> {
        self.command_source_aliases.get(&site_id).cloned().flatten()
    }

    pub(crate) fn pin_pre_analyzed_write(
        &mut self,
        site_id: SiteId,
        data: Arc<PreAnalyzedWriteMetadata>,
    ) {
        self.pre_analyzed_writes.insert(site_id, data);
    }

    pub(crate) fn pre_analyzed_write(
        &self,
        site_id: SiteId,
    ) -> Option<Arc<PreAnalyzedWriteMetadata>> {
        self.pre_analyzed_writes.get(&site_id).cloned()
    }

    pub(crate) fn mark_save_as_table_append(&mut self, site_id: SiteId) {
        self.save_as_table_append_sites.insert(site_id);
    }

    pub(crate) fn is_save_as_table_append(&self, site_id: SiteId) -> bool {
        self.save_as_table_append_sites.contains(&site_id)
    }

    pub(crate) fn mark_save_as_table_v1(&mut self, site_id: SiteId) {
        self.save_as_table_v1_sites.insert(site_id);
    }

    pub(crate) fn is_save_as_table_v1(&self, site_id: SiteId) -> bool {
        self.save_as_table_v1_sites.contains(&site_id)
    }

    pub(crate) fn set_creating_persistent_view(&mut self, view_name: Option<String>) {
        self.creating_persistent_view = view_name;
    }

    pub(crate) fn creating_persistent_view(&self) -> Option<&str> {
        self.creating_persistent_view.as_deref()
    }

    pub(crate) fn record_resolved_view(&mut self, fqn: &[String]) {
        self.resolved_persistent_views
            .insert(fqn.iter().map(|p| p.to_ascii_lowercase()).collect());
    }

    pub(crate) fn has_resolved_view(&self, fqn: &[String]) -> bool {
        let key: Vec<String> = fqn.iter().map(|p| p.to_ascii_lowercase()).collect();
        self.resolved_persistent_views.contains(&key)
    }

    pub(crate) fn pin_show_partitions(&mut self, command_id: CommandId, rows: Vec<String>) {
        self.cached_show_partitions.insert(command_id, rows);
    }

    pub(crate) fn take_show_partitions(&mut self, command_id: CommandId) -> Option<Vec<String>> {
        self.cached_show_partitions.remove(&command_id)
    }

    pub(crate) fn pin_insert_target(
        &mut self,
        site_id: SiteId,
        target: crate::services::command::write::insert::CachedWriteTableTarget,
    ) {
        self.cached_insert_targets.insert(site_id, target);
    }

    pub(crate) fn insert_target(
        &self,
        site_id: SiteId,
    ) -> Option<crate::services::command::write::insert::CachedWriteTableTarget> {
        self.cached_insert_targets.get(&site_id).cloned()
    }

    /// Pins resolved write target metadata for a command site within this operation.
    pub(crate) fn pin_write_target(
        &mut self,
        site: WriteTargetHandle,
        target: Arc<ResolvedWriteTarget>,
    ) {
        self.write_targets.insert(site, target);
    }

    pub(crate) fn write_target(
        &self,
        site: WriteTargetHandle,
    ) -> Option<&Arc<ResolvedWriteTarget>> {
        self.write_targets.get(&site)
    }

    pub(crate) fn pin_pending_temp_view(&mut self, site: SiteId, capture: PendingTempViewCapture) {
        self.pending_temp_views.insert(site, capture);
    }

    pub(crate) fn pending_temp_view(&self, site: SiteId) -> Option<&PendingTempViewCapture> {
        self.pending_temp_views.get(&site)
    }

    /// Exports only the captured host-owned resources reachable from `graph` so a stored view
    /// carries minimal, portable resources without unused handles.
    pub(crate) fn export_captured_resources_for_graph(
        &self,
        graph: &PlanGraph,
    ) -> CapturedViewResources {
        let mut captured = CapturedViewResources::default();
        let reachable_relations = graph.reachable_relations();
        for (idx, relation) in graph.relations().iter().enumerate() {
            if idx >= reachable_relations.len() || !reachable_relations[idx] {
                continue;
            }
            match &relation.kind {
                RelationKind::LocalRelation(local) => {
                    if let Some(key) = graph.symbols().get(local.binding_id) {
                        let handle = LocalRelationHandle(key.to_string());
                        if let Some(payload) = self.local_relations.get(&handle) {
                            captured.local_relations.insert(handle, payload.clone());
                        }
                    }
                }
                RelationKind::Extension(ext) => {
                    let handle = ExtensionHandle(ext.payload_id);
                    if let Some(payload) = self.extensions.get(&handle) {
                        captured.extensions.insert(handle, payload.clone());
                        if let HostExtension::InlineUdtf(udtf) = payload
                            && let Some(fragment) = &udtf.arguments
                        {
                            for expr in &fragment.expressions {
                                if let ExpressionKind::FunctionCall(call) = &expr.kind
                                    && let Deferred::Pending(syntax) = &call.function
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
            if let ExpressionKind::FunctionCall(call) = &expr.kind
                && let Deferred::Pending(syntax) = &call.function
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

    /// Registers `resources` afresh into this operation and remaps all graph-local resource
    /// handles (`LocalRelation`, inline UDFs, and extensions) inside `graph` so repeated or
    /// nested view imports never collide on local IDs.
    pub(crate) fn import_captured_resources_into_graph(
        &mut self,
        operation_id: u64,
        resources: &CapturedViewResources,
        graph: &mut PlanGraph,
    ) -> PlanServiceResult<()> {
        if resources.is_empty() {
            return Ok(());
        }
        let mut local_relation_map: HashMap<String, String> =
            HashMap::with_capacity(resources.local_relations.len());
        for (old_handle, payload) in &resources.local_relations {
            let handle = self.register_local_relation(operation_id, payload.clone())?;
            local_relation_map.insert(old_handle.0.clone(), handle.0);
        }
        let mut inline_udf_map: HashMap<u32, u32> =
            HashMap::with_capacity(resources.inline_udfs.len());
        for (&old_handle, udf) in &resources.inline_udfs {
            let handle = self.register_inline_udf(udf.clone())?;
            inline_udf_map.insert(old_handle.0, handle.0);
        }
        let mut ext_map: HashMap<u32, u32> = HashMap::with_capacity(resources.extensions.len());
        for (&old_handle, ext) in &resources.extensions {
            let mut ext_cloned = ext.clone();
            if let HostExtension::InlineUdtf(ref mut udtf) = ext_cloned
                && !inline_udf_map.is_empty()
                && let Some(fragment) = &mut udtf.arguments
            {
                for expr in &mut fragment.expressions {
                    if let ExpressionKind::FunctionCall(ref mut call) = expr.kind
                        && let Deferred::Pending(ref mut syntax) = call.function
                        && let Some(ref mut inline_id) = syntax.inline_id
                        && let Some(&mapped) = inline_udf_map.get(inline_id)
                    {
                        *inline_id = mapped;
                    }
                }
            }
            let handle = self.register_extension(ext_cloned)?;
            ext_map.insert(old_handle.0, handle.0);
        }

        let relation_count = graph.relations().len();
        for idx in 0..relation_count {
            let relation_id = RelationId(idx as u32);
            let remapped_binding = match graph.relation(relation_id).map(|r| &r.kind) {
                Some(RelationKind::LocalRelation(local)) => graph
                    .symbols()
                    .get(local.binding_id)
                    .and_then(|old| local_relation_map.get(old))
                    .cloned(),
                _ => None,
            };
            if let Some(key) = remapped_binding {
                let sym = graph.intern_symbol(&key).map_err(PlanBackendError::from)?;
                if let Some(relation) = graph.relation_mut(relation_id)
                    && let RelationKind::LocalRelation(ref mut local) = relation.kind
                {
                    local.binding_id = sym;
                }
                continue;
            }
            if let Some(relation) = graph.relation_mut(relation_id)
                && let RelationKind::Extension(ext) = &mut relation.kind
                && let Some(&mapped) = ext_map.get(&ext.payload_id)
            {
                ext.payload_id = mapped;
            }
        }

        if !inline_udf_map.is_empty() {
            let expr_count = graph.expressions().len();
            for idx in 0..expr_count {
                let expr_id = ExpressionId(idx as u32);
                if let Some(expr) = graph.expression_mut(expr_id)
                    && let ExpressionKind::FunctionCall(ref mut call) = expr.kind
                    && let Deferred::Pending(ref mut syntax) = call.function
                    && let Some(ref mut inline_id) = syntax.inline_id
                    && let Some(&mapped) = inline_udf_map.get(inline_id)
                {
                    *inline_id = mapped;
                }
            }
        }
        Ok(())
    }
}
