// SPDX-License-Identifier: Apache-2.0

mod catalog;
mod extension;
mod function;
mod helpers;
mod path;
mod table;
mod view;

use std::io::Cursor;
use std::sync::Arc;

use arrow::ipc::reader::StreamReader;
use arrow::record_batch::RecordBatch;
use arrow_schema::Schema;
use datafusion::datasource::empty::EmptyTable;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::prelude::SessionContext;
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::array::record_batch::cast_record_batch_positionally;
use sail_common_datafusion::catalog::{TableKind, TemporaryViewPlan};
use sail_common_datafusion::datasource::DataSourceRegistry;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_data_source::listing::ListingPhysicalPlanner;
use sail_plan_analyzer::analysis::{
    CommandResolutionAction, ExternalSchemaDescription, ExternalSourceDescription,
    ResolvedSourcePayload,
};
use sail_plan_backend::arrow::{schema_from_arrow, schema_to_arrow};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::registry::{
    FunctionKernels, PinnedScanProvider, PinnedSource, ResourceBindingKey, TableProviderScanAdapter,
};
use sail_plan_core::graph::{CommandEffects, PlanRoot, SourceCapabilities, SymbolTable};
use sail_plan_engine::runtime::{SnapshotLookupSelector, SourceLookupRequest, SourceLookupSyntax};

use crate::config::ServicePlanConfig;
use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{
    EvaluationContext, ExtensionHandle, HostLocalRelation, PlanningOperation, SqlFrontend,
    parse_multipart_identifier,
};
use crate::services::command;
use crate::services::command::write::lake_source_for_format;
use crate::services::source::catalog::NamedTableRequest;
use crate::services::source::extension::resolve_relation_extension;
use crate::services::source::function::resolve_table_function_source;
use crate::services::source::helpers::{option_pairs, selector_tag};
use crate::services::source::path::looks_like_url;

/// Resolves one self-contained `SourceLookupRequest`, pinning providers, local relations, or
/// command builders inside `op.registry` under `scope_id`, and returns the portable
/// `ResolvedSourcePayload`.
pub async fn resolve_source_request(
    op: &mut PlanningOperation,
    origins: &mut OriginMap,
    scope_id: u32,
    request: &SourceLookupRequest,
) -> PlanServiceResult<ResolvedSourcePayload> {
    match &request.syntax {
        SourceLookupSyntax::Command { command_fragment } => {
            let PlanRoot::Command(command_id) = command_fragment.root() else {
                return Err(PlanServiceError::InvalidInput(
                    "command source lookup fragment is missing command root".to_string(),
                ));
            };
            let desc =
                command::resolve(op, command_fragment.as_ref(), origins, command_id, scope_id)
                    .await?;
            return Ok(ResolvedSourcePayload::Schema(desc));
        }
        SourceLookupSyntax::TableFunction {
            name,
            arguments,
            argument_names,
            table_arguments,
            ..
        } => {
            return resolve_table_function_source(
                op,
                origins,
                scope_id,
                request,
                arguments.as_deref(),
                argument_names.as_slice(),
                table_arguments.as_slice(),
                name,
            )
            .await;
        }
        SourceLookupSyntax::Extension {
            kind, payload_id, ..
        } => {
            return resolve_relation_extension(
                op,
                scope_id,
                request.site.0,
                ExtensionHandle(*payload_id),
                kind,
            )
            .await;
        }
        _ => {}
    }

    let resolution = SourceResolutionContext {
        context: &op.context,
        config: &op.config,
        eval_context: &op.eval_context,
        kernels: Arc::clone(&op.kernels),
        sql_frontend: op.sql_frontend.clone(),
        listing_planner: Arc::clone(&op.listing_planner),
        scope_id,
        selector_key: selector_tag(&request.selector),
        selector: &request.selector,
        metadata_references: &request.metadata_references,
    };
    let catalog_state = &mut op.catalog_state;
    let registry = &mut op.registry;

    match &request.syntax {
        SourceLookupSyntax::DataSource {
            format,
            schema,
            paths,
            options,
            ..
        } => {
            let format = match format {
                Some(format) => format.clone(),
                None => resolution.config.default_table_file_format.clone(),
            }
            .to_ascii_lowercase();
            let mut options = option_pairs(options);
            let mut paths = paths.clone();
            let path_option = options
                .iter()
                .filter(|(k, _)| k.eq_ignore_ascii_case("path"))
                .map(|(_, v)| v.clone())
                .collect::<Vec<_>>();
            let lake_source_opt = lake_source_for_format(resolution.context, &format);
            if lake_source_opt
                .as_ref()
                .is_some_and(|src| !src.supports_user_read_schema())
                && schema.is_some()
            {
                return Err(PlanServiceError::Unsupported(format!(
                    "{format} does not support user specified schema"
                )));
            }
            if lake_source_opt
                .as_ref()
                .is_some_and(|src| src.resolves_single_path_as_table())
            {
                if let Some(first) = path_option.first() {
                    if path_option.iter().skip(1).any(|v| v != first) {
                        return Err(PlanServiceError::InvalidInput(
                            "Conflicting case-insensitive path options".to_string(),
                        ));
                    }
                    if !paths.is_empty() {
                        return Err(PlanServiceError::InvalidInput(
                            "Cannot specify both a path option and load paths".to_string(),
                        ));
                    }
                    paths.push(first.clone());
                    options.retain(|(k, _)| !k.eq_ignore_ascii_case("path"));
                }
                if let [path] = paths.as_slice()
                    && !path.contains(['/', '\\'])
                    && !looks_like_url(path)
                {
                    let parts = parse_multipart_identifier(path)?;
                    return resolution
                        .resolve_named_table(
                            registry,
                            catalog_state,
                            origins,
                            NamedTableRequest {
                                parent_origin: request.origin,
                                parts,
                                options,
                                format_required: Some(format.as_str()),
                            },
                        )
                        .await;
                }
            } else if !path_option.is_empty() {
                let is_builtin_file = matches!(
                    format.as_str(),
                    "parquet" | "csv" | "json" | "avro" | "text" | "binaryfile" | "arrow" | "orc"
                );
                if is_builtin_file {
                    if paths.is_empty() {
                        paths.push(path_option[0].clone());
                    }
                    options.retain(|(k, _)| !k.eq_ignore_ascii_case("path"));
                }
            }
            let explicit_schema = schema
                .as_ref()
                .map(|desc| schema_to_arrow(&desc.symbols, &desc.data_types, &desc.schema))
                .transpose()?;
            let desc = resolution
                .resolve_data_source_by_path(
                    registry,
                    catalog_state,
                    format,
                    paths,
                    options,
                    explicit_schema,
                )
                .await?;
            Ok(ResolvedSourcePayload::Table(desc))
        }
        SourceLookupSyntax::NamedTable { name, options } => {
            let options = option_pairs(options);

            // Fast schema-only stub for existing unified temporary views when validating a
            // `CREATE TEMPORARY VIEW` query so deep chains of temporary views validate in O(1)
            // per level instead of re-expanding all inner views.
            if request.use_temp_view_schema_stub
                && options.is_empty()
                && matches!(request.selector, SnapshotLookupSelector::Latest)
                && let Ok(catalog_manager) = resolution.context.extension::<CatalogManager>()
                && let Ok(Some(status)) = catalog_manager.find_temporary_view(name).await
                && let TableKind::TemporaryView {
                    plan: TemporaryViewPlan::Unified { schema, .. },
                    ..
                }
                | TableKind::GlobalTemporaryView {
                    plan: TemporaryViewPlan::Unified { schema, .. },
                    ..
                } = status.kind
            {
                let mut symbols = SymbolTable::new();
                let mut data_types = Vec::new();
                let portable_schema =
                    schema_from_arrow(&mut symbols, &mut data_types, schema.as_ref())?;
                let leaf = name.last().map(String::as_str).unwrap_or("view");
                let empty_provider: Arc<dyn PinnedScanProvider> = Arc::new(
                    TableProviderScanAdapter::new(Arc::new(EmptyTable::new(Arc::clone(&schema)))),
                );
                let pinned = PinnedSource {
                    binding_key: ResourceBindingKey {
                        format: "temp_view".to_string(),
                        identifier: leaf.to_string(),
                        snapshot_version: None,
                    },
                    provider: empty_provider,
                    arrow_schema: Arc::clone(&schema),
                    snapshot_version: None,
                };
                registry.register_source(scope_id, pinned);
                let key_format = symbols
                    .intern("temp_view")
                    .map_err(PlanBackendError::from)?;
                let key_identifier = symbols.intern(leaf).map_err(PlanBackendError::from)?;
                return Ok(ResolvedSourcePayload::Table(ExternalSourceDescription {
                    symbols,
                    data_types,
                    key_format,
                    key_identifier,
                    schema: portable_schema,
                    capabilities: SourceCapabilities::batch_default(),
                    primary_key: Vec::new(),
                    snapshot_version: None,
                    snapshot_row_count_exact: None,
                }));
            }

            // Check `<format>.<path>` syntax when `<format>` is a registered data source.
            if let [format_part, path_part] = name.as_slice() {
                let format = format_part.to_ascii_lowercase();
                if let Ok(data_source_registry) =
                    resolution.context.extension::<DataSourceRegistry>()
                    && data_source_registry.get_data_source(&format).is_ok()
                {
                    let desc = resolution
                        .resolve_data_source_by_path(
                            registry,
                            catalog_state,
                            format,
                            vec![path_part.clone()],
                            options,
                            None,
                        )
                        .await?;
                    return Ok(ResolvedSourcePayload::Table(desc));
                }
            }

            resolution
                .resolve_named_table(
                    registry,
                    catalog_state,
                    origins,
                    NamedTableRequest {
                        parent_origin: request.origin,
                        parts: name.clone(),
                        options,
                        format_required: None,
                    },
                )
                .await
        }
        SourceLookupSyntax::LocalRelation { binding_id } => {
            let payload = catalog_state.local_relation(binding_id).ok_or_else(|| {
                PlanServiceError::InvalidInput(format!(
                    "missing local relation payload for '{binding_id}'"
                ))
            })?;
            let (arrow_schema, batches) = decode_local_relation(payload)?;
            let exec =
                MemorySourceConfig::try_new_exec(&[batches], Arc::clone(&arrow_schema), None)?;
            registry.register_local_relation(scope_id, binding_id.clone(), exec);
            let mut symbols = SymbolTable::new();
            let mut data_types = Vec::new();
            let schema = schema_from_arrow(&mut symbols, &mut data_types, arrow_schema.as_ref())?;
            Ok(ResolvedSourcePayload::Schema(ExternalSchemaDescription {
                symbols,
                data_types,
                schema,
                result: None,
                schema_bindings: Vec::new(),
                dynamic_expressions: Vec::new(),
                insert_mode_override: None,
                defer_command_expressions: false,
                insert_defaults: None,
                action: CommandResolutionAction::Keep,
                effects: CommandEffects::read_only(),
                volatile: false,
                skipped: false,
                executable_inputs: None,
                requires_driver_handle: false,
                physical_requirements: None,
            }))
        }
        SourceLookupSyntax::DynamicTable {
            name_expression,
            options,
            ..
        } => {
            let Some(name_frag) = name_expression.as_deref() else {
                return Err(PlanServiceError::InvalidInput(
                    "dynamic table identifier expression is missing".to_string(),
                ));
            };
            let scalar = resolution
                .evaluate_temporal_fragment(name_frag, false, catalog_state)
                .await?;
            let raw_name = match scalar.try_as_str() {
                Some(Some(s)) => s.to_string(),
                _ => {
                    return Err(PlanServiceError::InvalidInput(
                        "IDENTIFIER clause must evaluate to a non-null string".to_string(),
                    ));
                }
            };
            let name = parse_multipart_identifier(&raw_name)?;
            let options = option_pairs(options);
            if let [format_part, path_part] = name.as_slice() {
                let format = format_part.to_ascii_lowercase();
                if let Ok(data_source_registry) =
                    resolution.context.extension::<DataSourceRegistry>()
                    && data_source_registry.get_data_source(&format).is_ok()
                {
                    let desc = resolution
                        .resolve_data_source_by_path(
                            registry,
                            catalog_state,
                            format,
                            vec![path_part.clone()],
                            options,
                            None,
                        )
                        .await?;
                    return Ok(ResolvedSourcePayload::Table(desc));
                }
            }
            resolution
                .resolve_named_table(
                    registry,
                    catalog_state,
                    origins,
                    NamedTableRequest {
                        parent_origin: request.origin,
                        parts: name,
                        options,
                        format_required: None,
                    },
                )
                .await
        }
        SourceLookupSyntax::Command { .. }
        | SourceLookupSyntax::TableFunction { .. }
        | SourceLookupSyntax::Extension { .. } => unreachable!(),
    }
}

pub(in crate::services::source) struct SourceResolutionContext<'a> {
    pub context: &'a SessionContext,
    pub config: &'a ServicePlanConfig,
    pub eval_context: &'a EvaluationContext,
    pub kernels: Arc<dyn FunctionKernels>,
    pub sql_frontend: Option<Arc<dyn SqlFrontend>>,
    pub listing_planner: Arc<ListingPhysicalPlanner>,
    pub scope_id: u32,
    pub selector_key: String,
    pub selector: &'a SnapshotLookupSelector,
    pub metadata_references: &'a [Vec<String>],
}

fn decode_local_relation(
    payload: &HostLocalRelation,
) -> PlanServiceResult<(Arc<Schema>, Vec<RecordBatch>)> {
    let mut ipc_schema: Option<Arc<Schema>> = None;
    let mut batches = Vec::new();
    if let Some(bytes) = &payload.data
        && !bytes.is_empty()
    {
        let reader = StreamReader::try_new(Cursor::new(bytes.as_slice()), None)
            .map_err(PlanBackendError::from)?;
        ipc_schema = Some(reader.schema());
        for batch in reader {
            batches.push(batch.map_err(PlanBackendError::from)?);
        }
    }
    if let Some(target_schema) = &payload.schema {
        let cast_batches = batches
            .into_iter()
            .map(|batch| {
                cast_record_batch_positionally(batch, Arc::clone(target_schema))
                    .map_err(PlanBackendError::from)
            })
            .collect::<Result<Vec<_>, _>>()?;
        return Ok((Arc::clone(target_schema), cast_batches));
    }
    if let Some(schema) = ipc_schema {
        return Ok((schema, batches));
    }
    Ok((Arc::new(Schema::empty()), Vec::new()))
}
