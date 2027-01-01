// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::collections::HashMap;
use std::iter;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema};
use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::TableAccessPurpose;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::CatalogProvider;
use sail_catalog::storage_credentials::begin_table_access_and_install_credentials;
use sail_catalog::utils::quote_name_if_needed;
use sail_common_datafusion::catalog::{
    TableColumnStatus, TableKind, TemporaryViewPlan, UnifiedViewCapturedSource,
    ViewResolutionContext,
};
use sail_common_datafusion::datasource::{DataSourceRegistry, OptionLayer, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::metadata::TYPE_METADATA_KEYS;
use sail_common_datafusion::variant::VARIANT_METADATA_MARKER_KEY;
use sail_plan_analyzer::analysis::{ExternalViewDescription, ResolvedSourcePayload};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::registry::{
    LogicalPlanScanAdapter, PinnedScanProvider, PinnedSource, ResourceBindingKey, ResourceRegistry,
    SnapshotAcquisitionKey, TableProviderScanAdapter,
};
use sail_plan_core::graph::{
    Deferred, Origin, PlanGraph, PlanRoot, RelationId, RelationKind, SourceSyntax,
};

use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{CatalogLookupState, CatalogScopeHandle, StoredUnifiedView};
use crate::services::source::SourceResolutionContext;
use crate::services::source::catalog::not_format_table_error;
use crate::services::source::helpers::{
    DataSourceScanAdapter, build_external_description, resolve_catalog_table_constraints,
};

pub(in crate::services::source) struct CatalogViewResolution<'a> {
    pub identifier: &'a str,
    pub name: &'a str,
    pub definition: &'a str,
    pub columns: &'a [TableColumnStatus],
    pub resolution_context: Option<&'a ViewResolutionContext>,
}

pub(in crate::services::source) struct TemporaryViewResolution<'a> {
    pub identifier: &'a str,
    pub database: &'a [String],
    pub name: &'a str,
    pub plan: TemporaryViewPlan,
    pub columns: Vec<TableColumnStatus>,
}

impl SourceResolutionContext<'_> {
    pub(in crate::services::source) fn resolve_catalog_view(
        &self,
        catalog_state: &mut CatalogLookupState,
        origins: &mut OriginMap,
        parent_origin: Origin,
        view: CatalogViewResolution<'_>,
    ) -> PlanServiceResult<ResolvedSourcePayload> {
        let frontend = self.sql_frontend.as_deref().ok_or_else(|| {
            PlanServiceError::Unsupported(format!(
                "view '{}' SQL resolution requires a SqlFrontend attached to PlanningOperation",
                view.identifier
            ))
        })?;
        let (mut fragment, view_origins) = frontend.translate_sql_query(
            view.definition,
            self.config.plan_context_with(
                self.eval_context.operation_id,
                self.eval_context.operation_timestamp_microseconds,
            ),
            catalog_state,
        )?;
        if let Some(view_ctx) = view.resolution_context {
            let catalog_manager = self.context.extension::<CatalogManager>()?;
            qualify_view_fragment_table_scans(
                &mut fragment,
                &catalog_manager,
                view_ctx,
                self.config.case_sensitive,
            )?;
        }
        let mut scope_stack = origins
            .get(parent_origin)
            .map(|entry| entry.scope_stack.clone())
            .unwrap_or_default();
        scope_stack.push(format!("view:{}", view.identifier));
        let offset = origins.merge_with_scopes(&view_origins, &scope_stack);
        let fallback = origins.record_detailed(
            format!("view {}", view.identifier),
            None,
            Some(view.identifier.to_string()),
            scope_stack,
        );
        fragment.remap_origins(offset, fallback);
        let alias = Some(
            fragment
                .intern_symbol(view.name)
                .map_err(PlanBackendError::from)?,
        );
        let column_names = view
            .columns
            .iter()
            .map(|c| {
                fragment
                    .intern_symbol(&c.name)
                    .map_err(PlanBackendError::from)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let view_identity = Some(
            fragment
                .intern_symbol(&format!("view:{}", view.identifier.to_ascii_lowercase()))
                .map_err(PlanBackendError::from)?,
        );
        Ok(ResolvedSourcePayload::View(ExternalViewDescription {
            fragment: Box::new(fragment),
            alias,
            column_names,
            view_identity,
        }))
    }

    pub(in crate::services::source) async fn resolve_temporary_view(
        &self,
        registry: &mut ResourceRegistry,
        catalog_state: &mut CatalogLookupState,
        origins: &mut OriginMap,
        parent_origin: Origin,
        view: TemporaryViewResolution<'_>,
    ) -> PlanServiceResult<ResolvedSourcePayload> {
        if let Some(provider) = view.plan.as_table_provider() {
            let adapter: Arc<dyn PinnedScanProvider> =
                Arc::new(TableProviderScanAdapter::new(Arc::clone(provider)));
            let arrow_schema = adapter.schema();
            let binding_key = ResourceBindingKey {
                format: "system".to_string(),
                identifier: view.identifier.to_string(),
                snapshot_version: None,
            };
            let pinned = PinnedSource {
                binding_key,
                provider: adapter,
                arrow_schema,
                snapshot_version: None,
            };
            registry.register_source(self.scope_id, pinned.clone());
            return Ok(ResolvedSourcePayload::Table(build_external_description(
                &pinned,
            )?));
        }
        if let Some(logical) = view.plan.as_logical() {
            let adapter: Arc<dyn PinnedScanProvider> =
                Arc::new(LogicalPlanScanAdapter::new(Arc::clone(logical)));
            let arrow_schema = adapter.schema();
            let binding_key = ResourceBindingKey {
                format: "view".to_string(),
                identifier: view.identifier.to_string(),
                snapshot_version: None,
            };
            let pinned = PinnedSource {
                binding_key,
                provider: adapter,
                arrow_schema,
                snapshot_version: None,
            };
            registry.register_source(self.scope_id, pinned.clone());
            return Ok(ResolvedSourcePayload::Table(build_external_description(
                &pinned,
            )?));
        }
        let Some((definition, _, captured_sources)) = view.plan.as_unified() else {
            return Err(PlanServiceError::Unsupported(format!(
                "temporary view '{}' was not created by the unified planner",
                view.identifier
            )));
        };
        let Some(stored_view) = definition.downcast_ref::<StoredUnifiedView>() else {
            return Err(PlanServiceError::Unsupported(format!(
                "temporary view '{}' has incompatible unified view payload",
                view.identifier
            )));
        };
        let stored_view = stored_view.clone();
        let captured_sources = captured_sources.to_vec();
        let view_display = quote_names(
            view.database
                .iter()
                .map(String::as_str)
                .chain(iter::once(view.name)),
        );
        let catalog_manager = self.context.extension::<CatalogManager>()?;
        for captured in &captured_sources {
            if let Some(any_provider) = &captured.session_catalog
                && let Some(provider) = any_provider.downcast_ref::<Arc<dyn CatalogProvider>>()
                && let Some(cat_name) = captured.table_name.as_ref().and_then(|n| n.first())
            {
                catalog_state.register_session_catalog(
                    CatalogScopeHandle(self.scope_id),
                    cat_name.clone(),
                    Arc::clone(provider),
                );
            }
            self.validate_captured_view_source(
                &catalog_manager,
                registry,
                catalog_state,
                &view_display,
                captured,
            )
            .await?;
        }
        let mut fragment = (*stored_view.graph).clone();
        catalog_state.import_captured_resources_into_graph(
            self.eval_context.operation_id,
            &stored_view.resources,
            &mut fragment,
        )?;
        let mut scope_stack = origins
            .get(parent_origin)
            .map(|entry| entry.scope_stack.clone())
            .unwrap_or_default();
        scope_stack.push(format!("view:{}", view.identifier));
        let fallback = origins.record_detailed(
            format!("view {}", view.identifier),
            None,
            Some(view.identifier.to_string()),
            scope_stack.clone(),
        );
        if stored_view.origins.is_empty() {
            fragment.reset_origins(fallback);
        } else {
            let offset = origins.merge_with_scopes(&stored_view.origins, &scope_stack);
            fragment.remap_origins(offset, fallback);
        }
        let alias = Some(
            fragment
                .intern_symbol(view.name)
                .map_err(PlanBackendError::from)?,
        );
        let column_names = view
            .columns
            .iter()
            .map(|c| {
                fragment
                    .intern_symbol(&c.name)
                    .map_err(PlanBackendError::from)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let view_identity = Some(
            fragment
                .intern_symbol(&format!(
                    "temp_view:{:x}",
                    Arc::as_ptr(&stored_view.graph) as usize
                ))
                .map_err(PlanBackendError::from)?,
        );
        Ok(ResolvedSourcePayload::View(ExternalViewDescription {
            fragment: Box::new(fragment),
            alias,
            column_names,
            view_identity,
        }))
    }

    async fn validate_captured_view_source(
        &self,
        catalog_manager: &CatalogManager,
        registry: &mut ResourceRegistry,
        catalog_state: &mut CatalogLookupState,
        view_display: &str,
        captured: &UnifiedViewCapturedSource,
    ) -> PlanServiceResult<()> {
        let data_source_registry = self.context.extension::<DataSourceRegistry>()?;
        let (current_schema, table_display) = if let Some(fqn) = &captured.table_name {
            let table_display = quote_names(fqn);
            let (table_status, resolved) = Self::find_catalog_object(
                catalog_manager,
                self.eval_context,
                catalog_state,
                fqn,
                false,
            )
            .await
            .map_err(|err| match err {
                CatalogError::NotFound(_, _) => PlanServiceError::InvalidInput(format!(
                    "[TABLE_OR_VIEW_NOT_FOUND] The table or view {table_display} referenced by temporary view {view_display} cannot be found."
                )),
                other => PlanServiceError::from(other),
            })?;
            let TableKind::Table {
                columns,
                constraints,
                location,
                format,
                partition_by,
                sort_by,
                bucket_by,
                properties,
                ..
            } = table_status.kind
            else {
                return Ok(());
            };
            let format = format.to_ascii_lowercase();
            if let Some(required) = &captured.format_required
                && !format.eq_ignore_ascii_case(required)
            {
                return Err(not_format_table_error(&fqn.join("."), required));
            }
            let identifier = fqn.join(".");
            let acquisition_key = SnapshotAcquisitionKey {
                format: format.clone(),
                identifier: identifier.clone(),
                selector: "latest".to_string(),
            };
            let current_schema = if let Some(existing) = registry.pins().get(&acquisition_key) {
                Arc::clone(&existing.arrow_schema)
            } else {
                let data_source_opt =
                    data_source_registry.get_data_source_if_registered(&format)?;
                let catalog_schema = Schema::new(
                    columns
                        .iter()
                        .map(|column| column.field())
                        .collect::<Vec<_>>(),
                );
                let is_registered_partitioned = !partition_by.is_empty()
                    && data_source_opt
                        .as_ref()
                        .is_some_and(|ds| ds.supports_registered_partitions())
                    && catalog_manager.tracks_file_partitions(fqn).unwrap_or(false);
                if is_registered_partitioned {
                    Arc::new(catalog_schema)
                } else {
                    let data_source = match data_source_opt {
                        Some(ds) => ds,
                        None => data_source_registry.get_data_source(&format)?,
                    };
                    let lakehouse_table = if let Some(resolved) = resolved {
                        let catalog_table = resolved.execution.catalog_table.clone();
                        Some(
                            begin_table_access_and_install_credentials(
                                self.context,
                                &catalog_table,
                                None,
                                resolved.execution,
                                TableAccessPurpose::DataRead,
                                resolved.initial_credentials,
                            )
                            .await?,
                        )
                    } else {
                        None
                    };
                    let lake_pins_snapshot = data_source_registry
                        .get_lake_source_if_supported(&format)?
                        .is_some_and(|source| source.pins_snapshot(&captured.options));
                    let resolved_constraints =
                        resolve_catalog_table_constraints(&constraints, &catalog_schema);
                    let source_info = SourceInfo {
                        paths: location.into_iter().collect(),
                        lakehouse_table,
                        schema: Some(catalog_schema),
                        constraints: resolved_constraints,
                        partition_by: partition_by.into_iter().map(|p| p.column).collect(),
                        bucket_by: bucket_by.map(Into::into),
                        sort_order: sort_by.into_iter().map(Into::into).collect(),
                        options: vec![
                            OptionLayer::TablePropertyList { items: properties },
                            OptionLayer::OptionList {
                                items: captured.options.clone(),
                            },
                        ],
                        read_case_sensitive: captured.read_case_sensitive,
                        snapshot_pins: lake_pins_snapshot
                            .then(|| catalog_state.lake_snapshot_pins()),
                    };
                    let table_source = data_source
                        .create_source(&self.context.state(), source_info)
                        .await?;
                    let provider = DataSourceScanAdapter::into_pinned_provider(
                        &self.context.state(),
                        Arc::clone(&data_source),
                        table_source,
                        Arc::clone(&self.listing_planner),
                    )
                    .await;
                    let arrow_schema = provider.schema();
                    let pinned = PinnedSource {
                        binding_key: ResourceBindingKey {
                            format,
                            identifier,
                            snapshot_version: None,
                        },
                        provider,
                        arrow_schema: Arc::clone(&arrow_schema),
                        snapshot_version: None,
                    };
                    let pinned = registry.pins().get_or_insert(acquisition_key, pinned);
                    Arc::clone(&pinned.arrow_schema)
                }
            };
            (current_schema, table_display)
        } else {
            let Some(format) = captured.format_required.as_deref() else {
                return Ok(());
            };
            let table_display = format!("{}.`{}`", format, captured.paths.join(","));
            let data_source = data_source_registry.get_data_source(format)?;
            let lake_pins_snapshot = data_source_registry
                .get_lake_source_if_supported(format)?
                .is_some_and(|source| source.pins_snapshot(&captured.options));
            let source_info = SourceInfo {
                paths: captured.paths.clone(),
                lakehouse_table: None,
                schema: None,
                constraints: Default::default(),
                partition_by: Vec::new(),
                bucket_by: None,
                sort_order: Vec::new(),
                options: vec![OptionLayer::OptionList {
                    items: captured.options.clone(),
                }],
                read_case_sensitive: captured.read_case_sensitive,
                snapshot_pins: lake_pins_snapshot.then(|| catalog_state.lake_snapshot_pins()),
            };
            let table_source = data_source
                .create_source(&self.context.state(), source_info)
                .await?;
            (table_source.schema(), table_display)
        };
        validate_view_table_schema(
            captured.schema.as_ref(),
            current_schema.as_ref(),
            captured.read_case_sensitive,
            view_display,
            &table_display,
        )
    }
}

fn validate_view_table_schema(
    stored: &Schema,
    current: &Schema,
    case_sensitive: bool,
    view_display: &str,
    table_display: &str,
) -> PlanServiceResult<()> {
    if stored.fields() == current.fields() {
        return Ok(());
    }
    let mut changes = Vec::new();
    let matches = match_view_fields(stored.fields(), current.fields(), case_sensitive);
    let mut path = Vec::new();
    for (field, found) in stored.fields().iter().zip(matches) {
        match found {
            ViewFieldMatch::Found(pos) => {
                let current_field = current.field(pos);
                if field.as_ref() != current_field {
                    path.clear();
                    path.push(field.name().clone());
                    validate_view_field(
                        field,
                        current_field,
                        case_sensitive,
                        &mut path,
                        &mut changes,
                    );
                }
            }
            ViewFieldMatch::Missing => {
                changes.push(format!("{} has been removed", quote_names([field.name()])));
            }
            ViewFieldMatch::Several(positions) => {
                let names: Vec<_> = positions
                    .iter()
                    .map(|&i| current.field(i).name().as_str())
                    .collect();
                changes.push(format!(
                    "{} matches more than one field: [{}]",
                    quote_names([field.name()]),
                    names.join(", ")
                ));
            }
        }
    }
    if !changes.is_empty() {
        let details = changes
            .iter()
            .map(|c| format!("- {c}"))
            .collect::<Vec<_>>()
            .join("\n");
        return Err(PlanServiceError::InvalidInput(format!(
            concat!(
                "[INCOMPATIBLE_COLUMN_CHANGES_AFTER_VIEW_WITH_PLAN_CREATION] View {view_name} plan ",
                "references table {table} whose data columns changed since the view plan was ",
                "initially captured.\nColumn changes:\n{details}\nThis indicates the table has ",
                "evolved and the view based on the plan must be recreated."
            ),
            view_name = view_display,
            table = table_display,
            details = details,
        )));
    }
    Ok(())
}

fn validate_view_field(
    stored: &Field,
    current: &Field,
    case_sensitive: bool,
    path: &mut Vec<String>,
    changes: &mut Vec<String>,
) {
    if stored == current {
        return;
    }
    if stored.is_nullable() != current.is_nullable() {
        changes.push(format!(
            "{} nullability has changed",
            quote_names(path.as_slice())
        ));
    }
    for key in TYPE_METADATA_KEYS
        .into_iter()
        .chain(iter::once(VARIANT_METADATA_MARKER_KEY))
    {
        if stored.metadata().get(key) != current.metadata().get(key) {
            changes.push(format!(
                "{} logical type metadata ({key}) has changed",
                quote_names(path.as_slice())
            ));
        }
    }
    validate_view_data_type(
        stored.data_type(),
        current.data_type(),
        case_sensitive,
        path,
        changes,
    );
}

fn validate_view_data_type(
    stored: &DataType,
    current: &DataType,
    case_sensitive: bool,
    path: &mut Vec<String>,
    changes: &mut Vec<String>,
) {
    if stored == current {
        return;
    }
    match (stored, current) {
        (a, b) if is_compatible_string_or_binary_storage(a, b) => {}
        (DataType::Struct(a), DataType::Struct(b)) => {
            let matches = match_view_fields(a, b, case_sensitive);
            let mut claimed = vec![false; b.len()];
            for (i, (field, found)) in a.iter().zip(matches).enumerate() {
                path.push(field.name().clone());
                match found {
                    ViewFieldMatch::Found(j) => {
                        claimed[j] = true;
                        if j != i {
                            changes.push(format!(
                                "{} field position has changed",
                                quote_names(path.as_slice())
                            ));
                        }
                        validate_view_field(field, &b[j], case_sensitive, path, changes);
                    }
                    ViewFieldMatch::Missing => {
                        changes.push(format!("{} has been removed", quote_names(path.as_slice())));
                    }
                    ViewFieldMatch::Several(positions) => {
                        let names: Vec<_> =
                            positions.iter().map(|&p| b[p].name().as_str()).collect();
                        changes.push(format!(
                            "{} matches more than one field: [{}]",
                            quote_names(path.as_slice()),
                            names.join(", ")
                        ));
                    }
                }
                path.pop();
            }
            for (j, field) in b.iter().enumerate() {
                if !claimed[j] {
                    path.push(field.name().clone());
                    changes.push(format!(
                        "nested field {} has been added",
                        quote_names(path.as_slice())
                    ));
                    path.pop();
                }
            }
        }
        (DataType::List(a), DataType::List(b))
        | (DataType::LargeList(a), DataType::LargeList(b))
        | (DataType::ListView(a), DataType::ListView(b))
        | (DataType::LargeListView(a), DataType::LargeListView(b)) => {
            path.push("element".to_string());
            validate_view_field(a, b, case_sensitive, path, changes);
            path.pop();
        }
        (DataType::FixedSizeList(a, sa), DataType::FixedSizeList(b, sb)) if sa == sb => {
            path.push("element".to_string());
            validate_view_field(a, b, case_sensitive, path, changes);
            path.pop();
        }
        (DataType::Map(a, sa), DataType::Map(b, sb)) if sa == sb => {
            path.push("entries".to_string());
            if a.is_nullable() != b.is_nullable() {
                changes.push(format!(
                    "{} nullability has changed",
                    quote_names(path.as_slice())
                ));
            }
            path.pop();
            match (a.data_type(), b.data_type()) {
                (DataType::Struct(af), DataType::Struct(bf)) if af.len() == 2 && bf.len() == 2 => {
                    path.push("key".to_string());
                    validate_view_field(&af[0], &bf[0], case_sensitive, path, changes);
                    path.pop();
                    path.push("value".to_string());
                    validate_view_field(&af[1], &bf[1], case_sensitive, path, changes);
                    path.pop();
                }
                _ => {
                    changes.push(format!(
                        "{} type has changed from {stored} to {current}",
                        quote_names(path.as_slice())
                    ));
                }
            }
        }
        (DataType::Dictionary(ka, va), DataType::Dictionary(kb, vb))
            if ka == kb && ka.is_integer() =>
        {
            validate_view_data_type(va, vb, case_sensitive, path, changes);
        }
        _ => {
            changes.push(format!(
                "{} type has changed from {stored} to {current}",
                quote_names(path.as_slice())
            ));
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum ViewFieldMatch {
    Found(usize),
    Missing,
    Several(Vec<usize>),
}

fn match_view_fields(
    stored: &Fields,
    current: &Fields,
    case_sensitive: bool,
) -> Vec<ViewFieldMatch> {
    fn group_key(field: &Field, case_sensitive: bool) -> Cow<'_, str> {
        if case_sensitive {
            Cow::Borrowed(field.name().as_str())
        } else {
            Cow::Owned(field.name().to_lowercase())
        }
    }

    let mut stored_groups: HashMap<Cow<'_, str>, Vec<usize>> = HashMap::with_capacity(stored.len());
    for (i, field) in stored.iter().enumerate() {
        stored_groups
            .entry(group_key(field, case_sensitive))
            .or_default()
            .push(i);
    }
    let mut current_groups: HashMap<Cow<'_, str>, Vec<usize>> =
        HashMap::with_capacity(current.len());
    for (i, field) in current.iter().enumerate() {
        current_groups
            .entry(group_key(field, case_sensitive))
            .or_default()
            .push(i);
    }

    let mut matches = Vec::with_capacity(stored.len());
    matches.resize_with(stored.len(), || ViewFieldMatch::Missing);

    for (key, stored_indices) in stored_groups {
        let Some(current_indices) = current_groups.remove(&key) else {
            continue;
        };
        if current_indices.len() > stored_indices.len() {
            for s_idx in stored_indices {
                matches[s_idx] = ViewFieldMatch::Several(current_indices.clone());
            }
            continue;
        }
        let mut stored_matched = vec![false; stored_indices.len()];
        let mut current_matched = vec![false; current_indices.len()];
        for k in 0..current_indices.len() {
            let s_idx = stored_indices[k];
            let c_idx = current_indices[k];
            if stored[s_idx].name() == current[c_idx].name() {
                stored_matched[k] = true;
                current_matched[k] = true;
                matches[s_idx] = ViewFieldMatch::Found(c_idx);
            }
        }
        for (s_k, &s_idx) in stored_indices.iter().enumerate() {
            if stored_matched[s_k] {
                continue;
            }
            let s_name = stored[s_idx].name();
            if let Some(c_k) = current_indices
                .iter()
                .enumerate()
                .position(|(k, &c_idx)| !current_matched[k] && current[c_idx].name() == s_name)
            {
                stored_matched[s_k] = true;
                current_matched[c_k] = true;
                matches[s_idx] = ViewFieldMatch::Found(current_indices[c_k]);
            }
        }
        let remaining_stored = stored_indices
            .into_iter()
            .enumerate()
            .filter_map(|(k, s_idx)| (!stored_matched[k]).then_some(s_idx));
        let remaining_current = current_indices
            .into_iter()
            .enumerate()
            .filter_map(|(k, c_idx)| (!current_matched[k]).then_some(c_idx));
        for (s_idx, c_idx) in remaining_stored.zip(remaining_current) {
            matches[s_idx] = ViewFieldMatch::Found(c_idx);
        }
    }
    matches
}

fn is_compatible_string_or_binary_storage(a: &DataType, b: &DataType) -> bool {
    let is_str =
        |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
    let is_bin = |t: &DataType| {
        matches!(
            t,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
        )
    };
    (is_str(a) && is_str(b)) || (is_bin(a) && is_bin(b))
}

fn quote_names<S: AsRef<str>>(names: impl IntoIterator<Item = S>) -> String {
    names
        .into_iter()
        .map(|name| quote_name_if_needed(name.as_ref()))
        .collect::<Vec<_>>()
        .join(".")
}

fn qualify_view_fragment_table_scans(
    fragment: &mut PlanGraph,
    manager: &CatalogManager,
    view_ctx: &ViewResolutionContext,
    case_sensitive: bool,
) -> PlanServiceResult<()> {
    let mut cte_names: Vec<String> = Vec::new();
    let mut rewrites: Vec<(RelationId, Vec<String>)> = Vec::new();
    let mut visited_rels = vec![false; fragment.relations().len()];
    if let PlanRoot::Relation(root_rel) = fragment.root() {
        collect_view_scan_rewrites(
            fragment,
            root_rel,
            manager,
            view_ctx,
            case_sensitive,
            &mut cte_names,
            &mut visited_rels,
            &mut rewrites,
        )?;
    }
    for (rel_id, qualified_parts) in rewrites {
        let mut syms = Vec::with_capacity(qualified_parts.len());
        for part in &qualified_parts {
            syms.push(
                fragment
                    .intern_symbol(part)
                    .map_err(PlanBackendError::from)?,
            );
        }
        if let Some(rel) = fragment.relation_mut(rel_id)
            && let RelationKind::Scan(scan) = &mut rel.kind
            && let Deferred::Pending(SourceSyntax::NamedTable { name, .. }) = &mut scan.source
        {
            *name = syms;
        }
    }
    Ok(())
}

fn collect_view_scan_rewrites(
    graph: &PlanGraph,
    rel_id: RelationId,
    manager: &CatalogManager,
    view_ctx: &ViewResolutionContext,
    case_sensitive: bool,
    cte_names: &mut Vec<String>,
    visited_rels: &mut [bool],
    rewrites: &mut Vec<(RelationId, Vec<String>)>,
) -> PlanServiceResult<()> {
    let idx = rel_id.0 as usize;
    if idx >= visited_rels.len() || visited_rels[idx] {
        return Ok(());
    }
    visited_rels[idx] = true;
    let Some(rel) = graph.relation(rel_id) else {
        return Ok(());
    };
    match &rel.kind {
        RelationKind::WithCtes(with_ctes) => {
            let saved_len = cte_names.len();
            for (name_sym, cte_rel) in &with_ctes.ctes {
                if with_ctes.recursive
                    && let Some(name) = graph.symbols().get(*name_sym)
                {
                    cte_names.push(name.to_string());
                }
                collect_view_scan_rewrites(
                    graph,
                    *cte_rel,
                    manager,
                    view_ctx,
                    case_sensitive,
                    cte_names,
                    visited_rels,
                    rewrites,
                )?;
                if !with_ctes.recursive
                    && let Some(name) = graph.symbols().get(*name_sym)
                {
                    cte_names.push(name.to_string());
                }
            }
            collect_view_scan_rewrites(
                graph,
                with_ctes.input,
                manager,
                view_ctx,
                case_sensitive,
                cte_names,
                visited_rels,
                rewrites,
            )?;
            cte_names.truncate(saved_len);
            return Ok(());
        }
        RelationKind::Scan(scan) => {
            if let Deferred::Pending(SourceSyntax::NamedTable { name, .. }) = &scan.source {
                let raw_parts: Vec<String> = name
                    .iter()
                    .filter_map(|s| graph.symbols().get(*s).map(ToString::to_string))
                    .collect();
                let is_cte = raw_parts.len() == 1
                    && cte_names.iter().any(|c| {
                        if case_sensitive {
                            c == &raw_parts[0]
                        } else {
                            c.eq_ignore_ascii_case(&raw_parts[0])
                        }
                    });
                if !is_cte && !raw_parts.is_empty() {
                    let qualified = manager.resolve_view_dependency(view_ctx, &raw_parts)?;
                    if qualified != raw_parts {
                        rewrites.push((rel_id, qualified));
                    }
                }
            }
        }
        _ => {}
    }
    let mut child_rels = Vec::new();
    rel.kind.push_inputs(&mut child_rels);
    for child in child_rels {
        collect_view_scan_rewrites(
            graph,
            child,
            manager,
            view_ctx,
            case_sensitive,
            cte_names,
            visited_rels,
            rewrites,
        )?;
    }
    let mut exprs = Vec::new();
    rel.kind.push_root_expressions(&mut exprs);
    let mut expr_stack = exprs;
    let mut visited_exprs = vec![false; graph.expressions().len()];
    while let Some(eid) = expr_stack.pop() {
        let eidx = eid.0 as usize;
        if eidx >= visited_exprs.len() || visited_exprs[eidx] {
            continue;
        }
        visited_exprs[eidx] = true;
        let Some(expr) = graph.expression(eid) else {
            continue;
        };
        let mut sub_rels = Vec::new();
        expr.push_subquery_relations(&mut sub_rels);
        for sub_rel in sub_rels {
            collect_view_scan_rewrites(
                graph,
                sub_rel,
                manager,
                view_ctx,
                case_sensitive,
                cte_names,
                visited_rels,
                rewrites,
            )?;
        }
        expr.push_children(&mut expr_stack);
    }
    Ok(())
}
