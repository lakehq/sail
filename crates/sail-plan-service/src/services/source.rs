// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::datasource::source_as_provider;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner};
use datafusion::prelude::SessionContext;
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion_expr::{TableProviderFilterPushDown, TableScanBuilder, TableSource, UNNAMED_TABLE};
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::catalog::{TableKind, TableStatus};
use sail_common_datafusion::datasource::{DataSourceRegistry, OptionLayer, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_data_source::listing::planner::ListingPhysicalPlanner;
use sail_plan_analyzer::analysis::ExternalSourceDescription;
use sail_plan_backend::arrow::schema_from_arrow;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::{
    PinnedScanProvider, PinnedSource, ResourceBindingKey, ResourceRegistry, SnapshotAcquisitionKey,
    TableProviderScanAdapter,
};
use sail_plan_core::graph::{SourceCapabilities, SymbolTable};
use sail_plan_engine::runtime::{
    DecodedSourceOption, SnapshotLookupSelector, SourceLookupRequest, SourceLookupSyntax,
};

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};

/// Resolves one `SourceLookupRequest`, pins its `TableProvider` inside `registry` under `scope_id`,
/// and returns the portable `ExternalSourceDescription` for import into `PlanGraph`.
pub async fn resolve_source_request(
    context: &SessionContext,
    config: &ServicePlanConfig,
    registry: &mut ResourceRegistry,
    scope_id: u32,
    request: &SourceLookupRequest,
) -> PlanServiceResult<ExternalSourceDescription> {
    let resolution = SourceResolutionContext {
        context,
        config,
        scope_id,
        selector_key: selector_tag(&request.selector),
    };
    match &request.syntax {
        SourceLookupSyntax::DataSource {
            format,
            paths,
            options,
        } => {
            let format = match format {
                Some(format) => format.clone(),
                None => config.default_table_file_format.clone(),
            }
            .to_ascii_lowercase();
            let options = option_pairs(options);
            resolution
                .resolve_data_source_by_path(registry, format, paths.clone(), options)
                .await
        }
        SourceLookupSyntax::NamedTable { name, options } => {
            let options = option_pairs(options);

            // Check `<format>.<path>` syntax when `<format>` is a registered data source.
            if let [format_part, path_part] = name.as_slice() {
                let format = format_part.to_ascii_lowercase();
                if let Ok(data_source_registry) = context.extension::<DataSourceRegistry>()
                    && data_source_registry.get_data_source(&format).is_ok()
                {
                    return resolution
                        .resolve_data_source_by_path(
                            registry,
                            format,
                            vec![path_part.clone()],
                            options,
                        )
                        .await;
                }
            }

            resolution
                .resolve_named_table(registry, name.clone(), options)
                .await
        }
    }
}

struct SourceResolutionContext<'a> {
    context: &'a SessionContext,
    config: &'a ServicePlanConfig,
    scope_id: u32,
    selector_key: String,
}

impl SourceResolutionContext<'_> {
    async fn resolve_data_source_by_path(
        &self,
        registry: &mut ResourceRegistry,
        format: String,
        paths: Vec<String>,
        options: Vec<(String, String)>,
    ) -> PlanServiceResult<ExternalSourceDescription> {
        let identifier = paths.join(",");
        let acquisition_key = SnapshotAcquisitionKey {
            format: format.clone(),
            identifier: identifier.clone(),
            selector: self.selector_key.clone(),
        };

        let pinned = if let Some(existing) = registry.pins().get(&acquisition_key) {
            existing
        } else {
            let data_source_registry = self.context.extension::<DataSourceRegistry>()?;
            let data_source = data_source_registry.get_data_source(&format)?;
            let source_info = SourceInfo {
                paths,
                lakehouse_table: None,
                schema: None,
                constraints: Default::default(),
                partition_by: vec![],
                bucket_by: None,
                sort_order: vec![],
                options: vec![OptionLayer::OptionList { items: options }],
                read_case_sensitive: self.config.case_sensitive,
                snapshot_pins: None,
            };
            let table_source = data_source
                .create_source(&self.context.state(), source_info)
                .await?;
            let provider = TableSourceScanAdapter::into_pinned_provider(table_source);
            let arrow_schema = provider.schema();
            let binding_key = ResourceBindingKey {
                format,
                identifier,
                snapshot_version: None,
            };
            let pinned = PinnedSource {
                binding_key,
                provider,
                arrow_schema,
                snapshot_version: None,
            };
            registry.pins().get_or_insert(acquisition_key, pinned)
        };

        registry.register_source(self.scope_id, pinned.clone());
        build_external_description(&pinned)
    }

    async fn resolve_named_table(
        &self,
        registry: &mut ResourceRegistry,
        parts: Vec<String>,
        options: Vec<(String, String)>,
    ) -> PlanServiceResult<ExternalSourceDescription> {
        let catalog_manager = self.context.extension::<CatalogManager>()?;
        let status = catalog_manager
            .get_table_or_view_with_case(&parts, self.config.case_sensitive)
            .await?;
        self.resolve_catalog_table_status(registry, status, options)
            .await
    }

    async fn resolve_catalog_table_status(
        &self,
        registry: &mut ResourceRegistry,
        status: TableStatus,
        options: Vec<(String, String)>,
    ) -> PlanServiceResult<ExternalSourceDescription> {
        let mut full_parts = Vec::new();
        if let Some(catalog) = &status.catalog {
            full_parts.push(catalog.clone());
        }
        full_parts.extend(status.database.clone());
        full_parts.push(status.name.clone());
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
                let format = format.to_ascii_lowercase();
                let acquisition_key = SnapshotAcquisitionKey {
                    format: format.clone(),
                    identifier: identifier.clone(),
                    selector: self.selector_key.clone(),
                };
                let pinned = if let Some(existing) = registry.pins().get(&acquisition_key) {
                    existing
                } else {
                    let data_source_registry = self.context.extension::<DataSourceRegistry>()?;
                    let data_source = data_source_registry.get_data_source(&format)?;
                    let schema = arrow_schema::Schema::new(
                        columns
                            .iter()
                            .map(|column| column.field())
                            .collect::<Vec<_>>(),
                    );
                    let source_info = SourceInfo {
                        paths: location.into_iter().collect(),
                        lakehouse_table: None,
                        schema: Some(schema),
                        constraints: Default::default(),
                        partition_by: partition_by
                            .into_iter()
                            .map(|partition| partition.column)
                            .collect(),
                        bucket_by: bucket_by.map(Into::into),
                        sort_order: sort_by.into_iter().map(Into::into).collect(),
                        options: vec![
                            OptionLayer::TablePropertyList { items: properties },
                            OptionLayer::OptionList { items: options },
                        ],
                        read_case_sensitive: self.config.case_sensitive,
                        snapshot_pins: None,
                    };
                    let table_source = data_source
                        .create_source(&self.context.state(), source_info)
                        .await?;
                    let provider = TableSourceScanAdapter::into_pinned_provider(table_source);
                    let arrow_schema = provider.schema();
                    let binding_key = ResourceBindingKey {
                        format,
                        identifier,
                        snapshot_version: None,
                    };
                    let pinned = PinnedSource {
                        binding_key,
                        provider,
                        arrow_schema,
                        snapshot_version: None,
                    };
                    registry.pins().get_or_insert(acquisition_key, pinned)
                };
                registry.register_source(self.scope_id, pinned.clone());
                build_external_description(&pinned)
            }
            TableKind::View { .. }
            | TableKind::TemporaryView { .. }
            | TableKind::GlobalTemporaryView { .. } => Err(PlanServiceError::Unsupported(
                "views and temporary views are not yet supported".to_string(),
            )),
        }
    }
}

struct TableSourceScanAdapter {
    table_source: Arc<dyn TableSource>,
}

impl TableSourceScanAdapter {
    fn into_pinned_provider(table_source: Arc<dyn TableSource>) -> Arc<dyn PinnedScanProvider> {
        if let Ok(provider) = source_as_provider(&table_source) {
            Arc::new(TableProviderScanAdapter::new(provider))
        } else {
            Arc::new(Self { table_source })
        }
    }
}

#[async_trait]
impl PinnedScanProvider for TableSourceScanAdapter {
    fn schema(&self) -> Arc<arrow_schema::Schema> {
        self.table_source.schema()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&datafusion_expr::Expr],
    ) -> PlanBackendResult<Vec<TableProviderFilterPushDown>> {
        Ok(self.table_source.supports_filters_pushdown(filters)?)
    }

    async fn scan(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[datafusion_expr::Expr],
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let scan = TableScanBuilder::new(UNNAMED_TABLE, Arc::clone(&self.table_source))
            .with_projection(projection.map(<[usize]>::to_vec))
            .with_filters(filters.to_vec())
            .build()?;
        let planner = DefaultPhysicalPlanner::default();
        let planning_context = PhysicalPlanningContext::default();
        let plan = ListingPhysicalPlanner
            .plan_table_scan(&planner, &scan, state, &planning_context)
            .await?
            .ok_or_else(|| {
                PlanBackendError::Unsupported(
                    "table source is neither a TableProvider nor a ListingTableSource".to_string(),
                )
            })?;
        Ok(plan)
    }
}

fn option_pairs(options: &[DecodedSourceOption]) -> Vec<(String, String)> {
    options
        .iter()
        .map(|option| (option.key.clone(), option.value.clone()))
        .collect()
}

fn selector_tag(selector: &SnapshotLookupSelector) -> String {
    match selector {
        SnapshotLookupSelector::Latest => "latest".to_string(),
        SnapshotLookupSelector::Version(version) => format!("version:{version}"),
        SnapshotLookupSelector::TimestampMicroseconds(timestamp) => {
            format!("timestamp:{timestamp}")
        }
        SnapshotLookupSelector::BranchOrTag(reference) => format!("ref:{reference}"),
    }
}

fn build_external_description(
    pinned: &PinnedSource,
) -> PlanServiceResult<ExternalSourceDescription> {
    let mut symbols = SymbolTable::new();
    let mut data_types = Vec::new();
    let key_format = symbols
        .intern(&pinned.binding_key.format)
        .map_err(PlanBackendError::from)?;
    let key_identifier = symbols
        .intern(&pinned.binding_key.identifier)
        .map_err(PlanBackendError::from)?;
    let snapshot_version = pinned
        .snapshot_version
        .as_deref()
        .map(|version| symbols.intern(version).map_err(PlanBackendError::from))
        .transpose()?;
    let schema = schema_from_arrow(&mut symbols, &mut data_types, pinned.arrow_schema.as_ref())?;
    Ok(ExternalSourceDescription {
        symbols,
        data_types,
        key_format,
        key_identifier,
        schema,
        capabilities: SourceCapabilities::batch_default(),
        snapshot_version,
        snapshot_row_count_exact: None,
    })
}
