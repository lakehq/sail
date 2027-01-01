// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::Schema;
use datafusion_common::DataFusionError;
use datafusion_expr::TableSource;
use sail_catalog::lakehouse::{LakehouseResolvedTable, TableAccessPurpose};
use sail_catalog::manager::CatalogManager;
use sail_catalog::storage_credentials::begin_table_access_and_install_credentials;
use sail_common_datafusion::catalog::{TableKind, TableStatus};
use sail_common_datafusion::datasource::{
    DataSourceRegistry, OptionLayer, RegisteredPartition, SourceInfo,
    get_partition_columns_and_file_schema,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakerelation::{
    LakeRelation, LakeRelationAccess, LakeRelationProvider, LakeRelationTimeTravel,
};
use sail_data_source::listing::{RegisteredTableSource, cast_catalog_partition_value};
use sail_data_source::parse_absolute_directory_url;
use sail_plan_analyzer::analysis::ResolvedSourcePayload;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::registry::{
    PinnedScanProvider, PinnedSource, ResourceBindingKey, ResourceRegistry, SnapshotAcquisitionKey,
};
use sail_plan_core::graph::Origin;
use sail_plan_engine::runtime::SnapshotLookupSelector;

use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::CatalogLookupState;
use crate::services::source::SourceResolutionContext;
use crate::services::source::helpers::{
    DataSourceScanAdapter, MultiDataSourceScanAdapter, RegisteredTableScanAdapter,
    apply_hidden_metadata_columns, build_external_description_with_hidden,
    canonical_read_options_tag, format_temporal_selector_tag, resolve_catalog_table_constraints,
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
        let identifier = full_parts
            .iter()
            .map(|part| {
                if part.contains('.') || part.contains('`') {
                    format!("`{}`", part.replace('`', "``"))
                } else {
                    part.clone()
                }
            })
            .collect::<Vec<_>>()
            .join(".");

        match status.kind {
            TableKind::Table {
                columns,
                comment: _,
                constraints,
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
                let raw_format = format;
                let format = raw_format.to_ascii_lowercase();
                let temporal_options = self.selector_options(&format, catalog_state).await?;
                let temporal_tag = format_temporal_selector_tag(&temporal_options);
                let read_options_tag = canonical_read_options_tag(&format, &options);
                let acquisition_key =
                    read_options_tag
                        .as_ref()
                        .map(|opt_tag| SnapshotAcquisitionKey {
                            format: format.clone(),
                            identifier: identifier.clone(),
                            selector: format!("{}{temporal_tag}{opt_tag}", self.selector_key),
                        });
                let pinned_pair = if self.metadata_references.is_empty()
                    && let Some(key) = acquisition_key.as_ref()
                    && let Some(existing) = registry.pins().get(key)
                {
                    (existing, Vec::new(), true)
                } else {
                    let data_source_registry = self.context.extension::<DataSourceRegistry>()?;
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
                    let registered_file_table = resolved
                        .as_ref()
                        .and_then(|r| r.registered_file_table.clone());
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
                    let lake_pins_snapshot = data_source_registry
                        .get_lake_source_if_supported(&format)?
                        .is_some_and(|source| source.pins_snapshot(&options));
                    let pins_snapshot = lake_pins_snapshot
                        && lake_relation.as_ref().is_none_or(|(_, relation)| {
                            relation.access() == LakeRelationAccess::DataRead
                                && !relation.selects_table_version()
                        })
                        && temporal_options.is_empty();
                    let mut option_layers = vec![
                        OptionLayer::TablePropertyList { items: properties },
                        OptionLayer::OptionList { items: options },
                    ];
                    if !temporal_options.is_empty() {
                        option_layers.push(OptionLayer::OptionList {
                            items: temporal_options,
                        });
                    }
                    let resolved_constraints =
                        resolve_catalog_table_constraints(&constraints, &schema);
                    let source_info = SourceInfo {
                        paths: location.into_iter().collect(),
                        lakehouse_table,
                        schema: Some(schema),
                        constraints: resolved_constraints,
                        partition_by: partition_by
                            .into_iter()
                            .map(|partition| partition.column)
                            .collect(),
                        bucket_by: bucket_by.map(Into::into),
                        sort_order: sort_by.into_iter().map(Into::into).collect(),
                        options: option_layers,
                        read_case_sensitive: self.config.case_sensitive,
                        snapshot_pins: pins_snapshot.then(|| catalog_state.lake_snapshot_pins()),
                    };
                    let maybe_registered = if lake_relation.is_none()
                        && !source_info.partition_by.is_empty()
                    {
                        let provider_opt =
                            data_source_registry.get_data_source_if_registered(&format)?;
                        let resolved_format =
                            provider_opt.as_ref().map_or(format.as_str(), |s| s.name());
                        let registered = registered_file_table.filter(|table| {
                            provider_opt
                                .as_ref()
                                .map_or(table.infer_reader_from_partitions, |s| {
                                    s.supports_registered_partitions()
                                })
                        });
                        if let Some(table) = registered {
                            let catalog_manager = self.context.extension::<CatalogManager>()?;
                            catalog_manager
                                .list_file_partitions(
                                    &full_parts,
                                    &vec![None; source_info.partition_by.len()],
                                )
                                .await?
                                .map(|partitions| {
                                    (resolved_format.to_string(), partitions, table.read_options)
                                })
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    let (provider, added_hidden, is_reusable): (
                        Arc<dyn PinnedScanProvider>,
                        Vec<(String, bool)>,
                        bool,
                    ) = if let Some((resolved_format, partitions, file_read_options)) =
                        maybe_registered
                    {
                        let schema_ref = source_info.schema.as_ref().ok_or_else(|| {
                            PlanServiceError::Backend(PlanBackendError::DataFusion(
                                DataFusionError::Internal("missing catalog schema".to_string()),
                            ))
                        })?;
                        if partitions.is_empty() {
                            log::warn!(
                                target: "sail_plan::resolver::query::catalog_partition",
                                "reading partitioned catalog table '{}' (partitioned by [{}]) with 0 registered partitions; \
                                 query will return 0 rows even if data files exist under the table location. \
                                 Run SHOW PARTITIONS to inspect registered partitions or register partitions in the catalog.",
                                full_parts.join("."),
                                source_info.partition_by.join(", "),
                            );
                            let table_source: Arc<dyn TableSource> =
                                Arc::new(RegisteredTableSource::try_new(
                                    resolved_format,
                                    source_info,
                                    vec![],
                                )?);
                            (
                                Arc::new(RegisteredTableScanAdapter {
                                    table_source,
                                    listing_planner: Arc::clone(&self.listing_planner),
                                }),
                                Vec::new(),
                                true,
                            )
                        } else {
                            let (fields, _) = get_partition_columns_and_file_schema(
                                schema_ref,
                                source_info.partition_by.clone(),
                            )?;
                            type PartitionGroupKey =
                                (String, Option<String>, Vec<(String, String)>);
                            let mut groups: BTreeMap<PartitionGroupKey, Vec<RegisteredPartition>> =
                                BTreeMap::new();
                            for partition in partitions {
                                let store = partition
                                    .location
                                    .as_deref()
                                    .and_then(parse_absolute_directory_url)
                                    .map(|url| format!("{}://{}", url.scheme(), url.authority()));
                                if partition.values.len() != fields.len() {
                                    return Err(PlanServiceError::InvalidInput(
                                        "catalog partition value count does not match its columns"
                                            .to_string(),
                                    ));
                                }
                                let zone = partition
                                    .time_zone
                                    .as_deref()
                                    .unwrap_or(&self.config.session_timezone);
                                let values = partition
                                    .values
                                    .into_iter()
                                    .zip(&fields)
                                    .map(|(value, field)| {
                                        cast_catalog_partition_value(
                                            value,
                                            field.data_type(),
                                            self.config.ansi_mode,
                                            zone,
                                        )
                                    })
                                    .collect::<datafusion_common::Result<Vec<_>>>()?;
                                let partition_format = partition.format.resolve(&resolved_format);
                                let partition_read_options = if partition_format == "csv" {
                                    partition.read_options
                                } else {
                                    vec![]
                                };
                                groups
                                    .entry((partition_format, store, partition_read_options))
                                    .or_default()
                                    .push(RegisteredPartition {
                                        location: partition.location,
                                        values,
                                    });
                            }
                            let mut adapters: Vec<Arc<dyn PinnedScanProvider>> =
                                Vec::with_capacity(groups.len());
                            let mut first_hidden = Vec::new();
                            for ((partition_format, _, read_options), group_parts) in groups {
                                let mut group_info = source_info.clone();
                                if !read_options.is_empty() {
                                    let index = group_info.options.partition_point(|layer| {
                                        matches!(layer, OptionLayer::TablePropertyList { .. })
                                    });
                                    group_info.options.insert(
                                        index,
                                        OptionLayer::OptionList {
                                            items: read_options,
                                        },
                                    );
                                }
                                if partition_format == resolved_format
                                    && !file_read_options.is_empty()
                                {
                                    group_info.options.insert(
                                        0,
                                        OptionLayer::OptionList {
                                            items: file_read_options.clone(),
                                        },
                                    );
                                }
                                let table_source: Arc<dyn TableSource> =
                                    Arc::new(RegisteredTableSource::try_new(
                                        partition_format,
                                        group_info,
                                        group_parts,
                                    )?);
                                let (table_source, hidden) = apply_hidden_metadata_columns(
                                    data_source_registry.as_ref(),
                                    table_source,
                                    self.metadata_references,
                                    self.config.case_sensitive,
                                )?;
                                if first_hidden.is_empty() {
                                    first_hidden = hidden;
                                }
                                adapters.push(Arc::new(RegisteredTableScanAdapter {
                                    table_source,
                                    listing_planner: Arc::clone(&self.listing_planner),
                                }));
                            }
                            if adapters.len() == 1 {
                                (adapters.remove(0), first_hidden, true)
                            } else {
                                let schema = adapters[0].schema();
                                (
                                    Arc::new(MultiDataSourceScanAdapter { schema, adapters }),
                                    first_hidden,
                                    true,
                                )
                            }
                        }
                    } else {
                        let data_source = data_source_registry.get_data_source(&raw_format)?;
                        let table_source = if let Some((provider, relation)) = lake_relation {
                            provider
                                .create_relation(&self.context.state(), source_info, relation)
                                .await?
                        } else {
                            data_source
                                .create_source(&self.context.state(), source_info)
                                .await?
                        };
                        let reusable = sail_data_source::reuse::is_reusable_source(&table_source);
                        let (table_source, added_hidden) = apply_hidden_metadata_columns(
                            data_source_registry.as_ref(),
                            table_source,
                            self.metadata_references,
                            self.config.case_sensitive,
                        )?;
                        let provider = DataSourceScanAdapter::into_pinned_provider(
                            &self.context.state(),
                            Arc::clone(&data_source),
                            table_source,
                            Arc::clone(&self.listing_planner),
                        )
                        .await;
                        (provider, added_hidden, reusable)
                    };
                    let arrow_schema = provider.schema();
                    let effective_opt_tag = match &read_options_tag {
                        Some(tag) if is_reusable => tag.clone(),
                        _ => format!("|unique:{}", registry.next_unique_binding_nonce()),
                    };
                    let binding_identifier =
                        if !temporal_tag.is_empty() || !effective_opt_tag.is_empty() {
                            format!("{identifier}{temporal_tag}{effective_opt_tag}")
                        } else {
                            identifier
                        };
                    let snapshot_version = (!temporal_tag.is_empty()
                        || !effective_opt_tag.is_empty()
                        || self.selector_key != "latest")
                        .then(|| format!("{}{temporal_tag}{effective_opt_tag}", self.selector_key));
                    let binding_key = ResourceBindingKey {
                        format,
                        identifier: binding_identifier,
                        snapshot_version: snapshot_version.clone(),
                    };
                    let pinned = PinnedSource {
                        binding_key,
                        provider,
                        arrow_schema,
                        snapshot_version,
                    };
                    if added_hidden.is_empty()
                        && is_reusable
                        && let Some(key) = acquisition_key
                    {
                        (
                            registry.pins().get_or_insert(key, pinned),
                            added_hidden,
                            true,
                        )
                    } else {
                        (pinned, added_hidden, is_reusable)
                    }
                };
                let (pinned, hidden_columns, is_reusable) = pinned_pair;
                registry.register_source(self.scope_id, pinned.clone());
                let mut desc = build_external_description_with_hidden(&pinned, &hidden_columns)?;
                desc.capabilities.is_reusable = is_reusable;
                Ok(ResolvedSourcePayload::Table(desc))
            }
            TableKind::View {
                definition,
                columns,
                resolution_context,
                ..
            } => {
                let mut view_fqn = Vec::new();
                if let Some(cat) = status.catalog.as_ref() {
                    view_fqn.push(cat.clone());
                }
                view_fqn.extend(status.database.iter().cloned());
                view_fqn.push(status.name.clone());
                if !view_fqn.is_empty() {
                    catalog_state.record_resolved_view(&view_fqn);
                }
                self.resolve_catalog_view(
                    catalog_state,
                    origins,
                    parent_origin,
                    CatalogViewResolution {
                        identifier: &identifier,
                        name: &status.name,
                        definition: &definition,
                        columns: &columns,
                        resolution_context: resolution_context.as_ref(),
                    },
                )
            }
            TableKind::TemporaryView { plan, columns, .. }
            | TableKind::GlobalTemporaryView { plan, columns, .. } => {
                if let Some(creating_view) = catalog_state.creating_persistent_view() {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "Cannot create view {creating_view} that references temporary view: [{identifier}]"
                    )));
                }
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
