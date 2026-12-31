// SPDX-License-Identifier: Apache-2.0

use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::{LakehouseResolvedTable, ResolveLakehouseTableRequest};
use sail_catalog::manager::CatalogManager;
use sail_catalog::utils::split_fqn_table;
use sail_common_datafusion::catalog::{LakehouseOperation, TableKind, TableStatus};
use sail_common_datafusion::datasource::DataSourceRegistry;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakerelation::LakeRelationResolution;
use sail_plan_analyzer::analysis::ResolvedSourcePayload;
use sail_plan_backend::registry::ResourceRegistry;
use sail_plan_core::graph::Origin;

use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{CatalogLookupState, EvaluationContext};
use crate::services::source::SourceResolutionContext;
use crate::services::source::table::CatalogTableResolution;

pub(in crate::services::source) struct NamedTableRequest<'a> {
    pub parent_origin: Origin,
    pub parts: Vec<String>,
    pub options: Vec<(String, String)>,
    pub format_required: Option<&'a str>,
}

impl SourceResolutionContext<'_> {
    pub(in crate::services::source) async fn resolve_named_table(
        &self,
        registry: &mut ResourceRegistry,
        catalog_state: &mut CatalogLookupState,
        origins: &mut OriginMap,
        request: NamedTableRequest<'_>,
    ) -> PlanServiceResult<ResolvedSourcePayload> {
        let catalog_manager = self.context.extension::<CatalogManager>()?;
        let catalog_tables_only = request.format_required.is_some();
        let lookup = Self::find_catalog_object(
            &catalog_manager,
            self.eval_context,
            catalog_state,
            &request.parts,
            catalog_tables_only,
        )
        .await;
        let ((status, resolved), lake_relation) = match lookup {
            Ok(found) => (found, None),
            Err(error @ CatalogError::NotFound(_, _))
            | Err(error @ CatalogError::NotSupported(_))
            | Err(error @ CatalogError::InvalidNamespace(_)) => {
                let Some((candidate_name, base_parts)) = request.parts.split_last() else {
                    return Err(error.into());
                };
                if base_parts.is_empty() {
                    return Err(error.into());
                }
                let base_lookup = match Self::find_catalog_object(
                    &catalog_manager,
                    self.eval_context,
                    catalog_state,
                    base_parts,
                    catalog_tables_only,
                )
                .await
                {
                    Ok(found) => found,
                    Err(
                        CatalogError::NotFound(_, _)
                        | CatalogError::NotSupported(_)
                        | CatalogError::InvalidNamespace(_)
                        | CatalogError::InvalidArgument(_),
                    ) => {
                        return Err(error.into());
                    }
                    Err(base_error) => return Err(base_error.into()),
                };
                let TableKind::Table { format, .. } = &base_lookup.0.kind else {
                    return Err(error.into());
                };
                let data_source_registry = self.context.extension::<DataSourceRegistry>()?;
                let Some(lake_source) =
                    data_source_registry.get_lake_source_if_supported(format.as_str())?
                else {
                    return Err(error.into());
                };
                let Some(relation_provider) = lake_source.relation_provider() else {
                    return Err(error.into());
                };
                match relation_provider.resolve_relation(candidate_name) {
                    LakeRelationResolution::Unrecognized => return Err(error.into()),
                    LakeRelationResolution::Unsupported { reason } => {
                        return Err(PlanServiceError::Unsupported(reason));
                    }
                    LakeRelationResolution::Supported(relation) => {
                        (base_lookup, Some((relation_provider, relation)))
                    }
                }
            }
            Err(error) => return Err(error.into()),
        };
        if let Some(required) = request.format_required {
            match &status.kind {
                TableKind::Table { format, .. } if format.eq_ignore_ascii_case(required) => {}
                _ => return Err(not_format_table_error(&request.parts.join("."), required)),
            }
        }
        self.resolve_catalog_table_status(
            registry,
            catalog_state,
            origins,
            request.parent_origin,
            CatalogTableResolution {
                status,
                resolved,
                lake_relation,
                options: request.options,
            },
        )
        .await
    }

    pub(in crate::services::source) async fn find_catalog_object(
        catalog_manager: &CatalogManager,
        eval_context: &EvaluationContext,
        catalog_state: &mut CatalogLookupState,
        parts: &[String],
        catalog_tables_only: bool,
    ) -> Result<(TableStatus, Option<LakehouseResolvedTable>), CatalogError> {
        if !catalog_tables_only {
            if let Some(cached) = catalog_state.get_cached(parts, false) {
                return Ok(cached.clone());
            }
            if let Some(view) = catalog_manager.find_temporary_view(parts).await? {
                let entry = (view, None);
                catalog_state.insert_cached(parts.to_vec(), entry.clone(), false);
                return Ok(entry);
            }
        }
        let fqn: Vec<String> = match eval_context.qualify_object_name(parts) {
            Some(fqn) => fqn,
            None => {
                if parts.is_empty() {
                    return Err(CatalogError::InvalidArgument(
                        "empty object name".to_string(),
                    ));
                }
                let default_catalog = catalog_manager.default_catalog()?.to_string();
                let default_database: Vec<String> = catalog_manager.default_database()?.into();
                match parts.len() {
                    1 => {
                        let mut out = Vec::with_capacity(default_database.len() + 2);
                        out.push(default_catalog);
                        out.extend(default_database);
                        out.push(parts[0].clone());
                        out
                    }
                    2 => vec![default_catalog, parts[0].clone(), parts[1].clone()],
                    _ => parts.to_vec(),
                }
            }
        };
        if let Some(cached) = catalog_state.get_cached(&fqn, catalog_tables_only).cloned() {
            if !catalog_tables_only {
                catalog_state.insert_cached(parts.to_vec(), cached.clone(), false);
            }
            return Ok(cached);
        }
        if catalog_tables_only
            && let Some(cached) = catalog_state.get_cached(&fqn, false).cloned()
            && matches!(cached.0.kind, TableKind::Table { .. })
        {
            catalog_state.insert_cached(fqn, cached.clone(), true);
            return Ok(cached);
        }
        let request = ResolveLakehouseTableRequest {
            catalog_table: fqn.clone(),
            operation: LakehouseOperation::Read,
            requested_format: None,
            options: Vec::new(),
        };
        let lookup_result = if catalog_tables_only {
            catalog_manager
                .get_lakehouse_table(&fqn, request.clone())
                .await
                .map(|(status, resolved)| (status, Some(resolved)))
        } else {
            catalog_manager
                .get_catalog_lakehouse_table_or_view(&fqn, request.clone())
                .await
        };
        let result = match lookup_result {
            Ok(found) => Ok(found),
            Err(
                orig_err @ (CatalogError::NotFound(_, _)
                | CatalogError::InvalidNamespace(_)
                | CatalogError::NotSupported(_)),
            ) => {
                if let Some(catalog_name) = fqn.first()
                    && let Some(provider) = catalog_state.session_catalog(catalog_name).cloned()
                {
                    let (_, database, table) = split_fqn_table(&fqn)?;
                    provider
                        .get_lakehouse_table(&database, table, request)
                        .await
                        .map(|(status, resolved)| (status, Some(resolved)))
                        .map_err(|_| orig_err)
                } else {
                    Err(orig_err)
                }
            }
            Err(other) => Err(other),
        }?;
        catalog_state.insert_cached(fqn.clone(), result.clone(), catalog_tables_only);
        if matches!(result.0.kind, TableKind::Table { .. }) {
            catalog_state.insert_cached(fqn, result.clone(), !catalog_tables_only);
        }
        if !catalog_tables_only {
            catalog_state.insert_cached(parts.to_vec(), result.clone(), false);
        }
        Ok(result)
    }
}

pub(in crate::services::source) fn not_format_table_error(
    name: &str,
    format: &str,
) -> PlanServiceError {
    let article = if format
        .chars()
        .next()
        .is_some_and(|c| matches!(c.to_ascii_lowercase(), 'a' | 'e' | 'i' | 'o' | 'u'))
    {
        "an"
    } else {
        "a"
    };
    PlanServiceError::InvalidInput(format!("Table `{name}` is not {article} {format} table."))
}
