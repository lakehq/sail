// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema;
use sail_catalog::lakehouse::{LakehouseResolvedTable, TableAccessPurpose};
use sail_catalog::storage_credentials::begin_table_access_and_install_credentials;
use sail_common_datafusion::catalog::{TableKind, TableStatus};
use sail_common_datafusion::datasource::{DataSourceRegistry, OptionLayer, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakerelation::{
    LakeRelation, LakeRelationAccess, LakeRelationProvider, LakeRelationTimeTravel,
};
use sail_plan_analyzer::analysis::ResolvedSourcePayload;
use sail_plan_backend::registry::{
    PinnedSource, ResourceBindingKey, ResourceRegistry, SnapshotAcquisitionKey,
};
use sail_plan_core::graph::Origin;
use sail_plan_engine::runtime::SnapshotLookupSelector;

use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::CatalogLookupState;
use crate::services::source::SourceResolutionContext;
use crate::services::source::helpers::{
    DataSourceScanAdapter, apply_hidden_metadata_columns, build_external_description_with_hidden,
    format_temporal_selector_tag,
};
use crate::services::source::view::{CatalogViewResolution, TemporaryViewResolution};

pub(in crate::services::source) struct CatalogTableResolution {
    pub status: TableStatus,
    pub resolved: Option<LakehouseResolvedTable>,
    pub lake_relation: Option<(Arc<dyn LakeRelationProvider>, LakeRelation)>,
    pub options: Vec<(String, String)>,
}

impl SourceResolutionContext<'_> {
    pub(in crate::services::source) async fn resolve_catalog_table_status(
        &self,
        registry: &mut ResourceRegistry,
        catalog_state: &mut CatalogLookupState,
        origins: &mut OriginMap,
        parent_origin: Origin,
        resolution: CatalogTableResolution,
    ) -> PlanServiceResult<ResolvedSourcePayload> {
        let CatalogTableResolution {
            status,
            resolved,
            lake_relation,
            options,
        } = resolution;
        let mut full_parts = Vec::new();
        if let Some(catalog) = &status.catalog {
            full_parts.push(catalog.clone());
        }
        full_parts.extend(status.database.clone());
        full_parts.push(status.name.clone());
        if let Some((_, relation)) = &lake_relation {
            full_parts.push(relation.name().to_string());
        }
        let identifier = full_parts.join(".");

        match status.kind {
            TableKind::Table {
                columns,
                comment: _,
                constraints: _,
                location,
                format,
                partition_by,
                sort_by,
                bucket_by,
                properties,
                is_external: _,
            } => {
                if let Some((_, relation)) = &lake_relation
                    && relation.time_travel() == LakeRelationTimeTravel::Unsupported
                    && !matches!(self.selector, SnapshotLookupSelector::Latest)
                {
                    if let Some(reason) = relation.time_travel_error() {
                        return Err(PlanServiceError::InvalidInput(reason.to_string()));
                    }
                    return Err(PlanServiceError::Unsupported(format!(
                        "SQL time travel is not supported for lake relation '{}'",
                        relation.name()
                    )));
                }
                let format = format.to_ascii_lowercase();
                let temporal_options = self.selector_options(&format, catalog_state).await?;
                let temporal_tag = format_temporal_selector_tag(&temporal_options);
                let acquisition_key = SnapshotAcquisitionKey {
                    format: format.clone(),
                    identifier: identifier.clone(),
                    selector: format!("{}{temporal_tag}", self.selector_key),
                };
                let pinned_pair = if self.metadata_references.is_empty()
                    && let Some(existing) = registry.pins().get(&acquisition_key)
                {
                    (existing, Vec::new())
                } else {
                    let data_source_registry = self.context.extension::<DataSourceRegistry>()?;
                    let data_source = data_source_registry.get_data_source(&format)?;
                    let schema = Schema::new(
                        columns
                            .iter()
                            .map(|column| column.field())
                            .collect::<Vec<_>>(),
                    );
                    let access_purpose = match &lake_relation {
                        Some((_, relation)) => match relation.access() {
                            LakeRelationAccess::MetadataRead => TableAccessPurpose::MetadataRead,
                            LakeRelationAccess::DataRead => TableAccessPurpose::DataRead,
                        },
                        None => TableAccessPurpose::DataRead,
                    };
                    let lakehouse_table = if let Some(resolved) = resolved {
                        let catalog_table = resolved.execution.catalog_table.clone();
                        Some(
                            begin_table_access_and_install_credentials(
                                self.context,
                                &catalog_table,
                                None,
                                resolved.execution,
                                access_purpose,
                                resolved.initial_credentials,
                            )
                            .await?,
                        )
                    } else {
                        None
                    };
                    let mut option_layers = vec![
                        OptionLayer::TablePropertyList { items: properties },
                        OptionLayer::OptionList { items: options },
                    ];
                    if !temporal_options.is_empty() {
                        option_layers.push(OptionLayer::OptionList {
                            items: temporal_options,
                        });
                    }
                    let source_info = SourceInfo {
                        paths: location.into_iter().collect(),
                        lakehouse_table,
                        schema: Some(schema),
                        constraints: Default::default(),
                        partition_by: partition_by
                            .into_iter()
                            .map(|partition| partition.column)
                            .collect(),
                        bucket_by: bucket_by.map(Into::into),
                        sort_order: sort_by.into_iter().map(Into::into).collect(),
                        options: option_layers,
                        read_case_sensitive: self.config.case_sensitive,
                        snapshot_pins: None,
                    };
                    let table_source = if let Some((provider, relation)) = lake_relation {
                        provider
                            .create_relation(&self.context.state(), source_info, relation)
                            .await?
                    } else {
                        data_source
                            .create_source(&self.context.state(), source_info)
                            .await?
                    };
                    let (table_source, added_hidden) = apply_hidden_metadata_columns(
                        data_source_registry.as_ref(),
                        table_source,
                        self.metadata_references,
                        self.config.case_sensitive,
                    )?;
                    let provider = DataSourceScanAdapter::into_pinned_provider(
                        Arc::clone(&data_source),
                        table_source,
                    );
                    let arrow_schema = provider.schema();
                    let snapshot_version = (!temporal_tag.is_empty()
                        || self.selector_key != "latest")
                        .then(|| format!("{}{temporal_tag}", self.selector_key));
                    let binding_key = ResourceBindingKey {
                        format,
                        identifier,
                        snapshot_version: snapshot_version.clone(),
                    };
                    let pinned = PinnedSource {
                        binding_key,
                        provider,
                        arrow_schema,
                        snapshot_version,
                    };
                    if added_hidden.is_empty() {
                        (
                            registry.pins().get_or_insert(acquisition_key, pinned),
                            added_hidden,
                        )
                    } else {
                        (pinned, added_hidden)
                    }
                };
                let (pinned, hidden_columns) = pinned_pair;
                registry.register_source(self.scope_id, pinned.clone());
                Ok(ResolvedSourcePayload::Table(
                    build_external_description_with_hidden(&pinned, &hidden_columns)?,
                ))
            }
            TableKind::View {
                definition,
                columns,
                ..
            } => self.resolve_catalog_view(
                catalog_state,
                origins,
                parent_origin,
                CatalogViewResolution {
                    identifier: &identifier,
                    name: &status.name,
                    definition: &definition,
                    columns: &columns,
                },
            ),
            TableKind::TemporaryView { plan, columns, .. }
            | TableKind::GlobalTemporaryView { plan, columns, .. } => {
                self.resolve_temporary_view(
                    registry,
                    catalog_state,
                    origins,
                    parent_origin,
                    TemporaryViewResolution {
                        identifier: &identifier,
                        database: &status.database,
                        name: &status.name,
                        plan,
                        columns,
                    },
                )
                .await
            }
        }
    }
}
