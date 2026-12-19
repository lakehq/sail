// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema as ArrowSchema;
use async_trait::async_trait;
use datafusion::datasource::source_as_provider;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner};
use datafusion::prelude::SessionContext;
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion_expr::{
    Expr as DfExpr, TableProviderFilterPushDown, TableScanBuilder, TableSource, UNNAMED_TABLE,
};
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::catalog::TableKind;
use sail_common_datafusion::datasource::{DataSourceRegistry, OptionLayer, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_data_source::listing::planner::ListingPhysicalPlanner;
use sail_plan_backend::arrow::schema_from_arrow;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::{
    PinnedScanProvider, PinnedSource, ResourceBindingKey, ResourceRegistry, SnapshotAcquisitionKey,
    TableProviderScanAdapter,
};
use sail_plan_core::graph::data_type::DataType;
use sail_plan_core::graph::resources::SourceCapabilities;
use sail_plan_core::graph::symbol::SymbolTable;
use sail_plan_engine::ExternalSourceDescription;
use sail_plan_engine::runtime::{
    DecodedSourceOption, SnapshotLookupSelector, SourceLookupRequest, SourceLookupSyntax,
};

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};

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
    fn schema(&self) -> Arc<ArrowSchema> {
        self.table_source.schema()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&DfExpr],
    ) -> PlanBackendResult<Vec<TableProviderFilterPushDown>> {
        Ok(self.table_source.supports_filters_pushdown(filters)?)
    }

    async fn scan(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        filters: &[DfExpr],
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let scan = TableScanBuilder::new(UNNAMED_TABLE, Arc::clone(&self.table_source))
            .with_projection(projection.map(<[usize]>::to_vec))
            .with_filters(filters.to_vec())
            .build()?;
        let planner = DefaultPhysicalPlanner::default();
        let planning_ctx = PhysicalPlanningContext::default();
        let exec = ListingPhysicalPlanner
            .plan_table_scan(&planner, &scan, state, &planning_ctx)
            .await?
            .ok_or_else(|| {
                PlanBackendError::Unsupported(
                    "table source is neither a TableProvider nor a ListingTableSource".to_string(),
                )
            })?;
        Ok(exec)
    }
}

fn decode_utf8(bytes: &[u8]) -> PlanServiceResult<String> {
    String::from_utf8(bytes.to_vec())
        .map_err(|e| PlanServiceError::InvalidInput(format!("non-UTF-8 identifier: {e}")))
}

fn decode_options(opts: &[DecodedSourceOption]) -> PlanServiceResult<Vec<(String, String)>> {
    let mut out = Vec::with_capacity(opts.len());
    for opt in opts {
        out.push((decode_utf8(&opt.key)?, decode_utf8(&opt.value)?));
    }
    Ok(out)
}

fn selector_tag(selector: &SnapshotLookupSelector) -> PlanServiceResult<String> {
    match selector {
        SnapshotLookupSelector::Latest => Ok("latest".to_string()),
        SnapshotLookupSelector::Version(v) => Ok(format!("version:{v}")),
        SnapshotLookupSelector::TimestampMicros(ts) => Ok(format!("timestamp:{ts}")),
        SnapshotLookupSelector::BranchOrTag(b) => Ok(format!("ref:{}", decode_utf8(b)?)),
    }
}

/// Resolves one `SourceLookupRequest`, pins its `TableProvider` inside `registry` under `scope_id`,
/// and returns the portable `ExternalSourceDescription` for import into `PlanGraph`.
pub async fn resolve_source_request(
    ctx: &SessionContext,
    config: &ServicePlanConfig,
    registry: &mut ResourceRegistry,
    scope_id: u32,
    request: &SourceLookupRequest,
) -> PlanServiceResult<ExternalSourceDescription> {
    let selector_key = selector_tag(&request.selector)?;
    match &request.syntax {
        SourceLookupSyntax::DataSource {
            format,
            paths,
            options,
        } => {
            let fmt = match format {
                Some(b) => decode_utf8(b)?,
                None => config.default_table_file_format.clone(),
            }
            .to_ascii_lowercase();
            let mut decoded_paths = Vec::with_capacity(paths.len());
            for p in paths {
                decoded_paths.push(decode_utf8(p)?);
            }
            let decoded_opts = decode_options(options)?;
            resolve_data_source_by_path(
                ctx,
                config,
                registry,
                scope_id,
                fmt,
                decoded_paths,
                decoded_opts,
                selector_key,
            )
            .await
        }
        SourceLookupSyntax::NamedTable { name, options } => {
            let mut parts = Vec::with_capacity(name.len());
            for part in name {
                parts.push(decode_utf8(part)?);
            }
            let decoded_opts = decode_options(options)?;

            // Check `<format>.<path>` syntax when `<format>` is a registered data source.
            if let [format_part, path_part] = parts.as_slice() {
                let fmt = format_part.to_ascii_lowercase();
                if let Ok(ds_reg) = ctx.extension::<DataSourceRegistry>()
                    && ds_reg.get_data_source(&fmt).is_ok()
                {
                    return resolve_data_source_by_path(
                        ctx,
                        config,
                        registry,
                        scope_id,
                        fmt,
                        vec![path_part.clone()],
                        decoded_opts,
                        selector_key,
                    )
                    .await;
                }
            }

            resolve_named_table(
                ctx,
                config,
                registry,
                scope_id,
                parts,
                decoded_opts,
                selector_key,
            )
            .await
        }
    }
}

async fn resolve_data_source_by_path(
    ctx: &SessionContext,
    config: &ServicePlanConfig,
    registry: &mut ResourceRegistry,
    scope_id: u32,
    format: String,
    paths: Vec<String>,
    options: Vec<(String, String)>,
    selector_key: String,
) -> PlanServiceResult<ExternalSourceDescription> {
    let identifier = paths.join(",");
    let acq_key = SnapshotAcquisitionKey {
        format: format.clone(),
        identifier: identifier.clone(),
        selector: selector_key,
    };

    let pinned = if let Some(existing) = registry.pins().get(&acq_key) {
        existing
    } else {
        let ds_registry = ctx.extension::<DataSourceRegistry>()?;
        let data_source = ds_registry.get_data_source(&format)?;
        let info = SourceInfo {
            paths,
            lakehouse_table: None,
            schema: None,
            constraints: Default::default(),
            partition_by: vec![],
            bucket_by: None,
            sort_order: vec![],
            options: vec![OptionLayer::OptionList { items: options }],
            read_case_sensitive: config.case_sensitive,
            snapshot_pins: None,
        };
        let table_source = data_source.create_source(&ctx.state(), info).await?;
        let provider = TableSourceScanAdapter::into_pinned_provider(table_source);
        let arrow_schema = provider.schema();
        let binding_key = ResourceBindingKey {
            format: format.clone(),
            identifier: identifier.clone(),
            snapshot_version: None,
        };
        let pinned = PinnedSource {
            binding_key,
            provider,
            arrow_schema,
            snapshot_version: None,
        };
        registry.pins().get_or_insert(acq_key, pinned)
    };

    registry.register_source(scope_id, pinned.clone());
    build_external_description(&pinned)
}

async fn resolve_named_table(
    ctx: &SessionContext,
    config: &ServicePlanConfig,
    registry: &mut ResourceRegistry,
    scope_id: u32,
    parts: Vec<String>,
    options: Vec<(String, String)>,
    selector_key: String,
) -> PlanServiceResult<ExternalSourceDescription> {
    let catalog_manager = ctx.extension::<CatalogManager>()?;
    let status = catalog_manager.get_table_or_view(&parts).await?;
    resolve_catalog_table_status(
        ctx,
        config,
        registry,
        scope_id,
        status,
        options,
        selector_key,
    )
    .await
}

async fn resolve_catalog_table_status(
    ctx: &SessionContext,
    config: &ServicePlanConfig,
    registry: &mut ResourceRegistry,
    scope_id: u32,
    status: sail_common_datafusion::catalog::TableStatus,
    options: Vec<(String, String)>,
    selector_key: String,
) -> PlanServiceResult<ExternalSourceDescription> {
    let mut full_parts = Vec::new();
    if let Some(cat) = &status.catalog {
        full_parts.push(cat.clone());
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
            let fmt = format.to_ascii_lowercase();
            let acq_key = SnapshotAcquisitionKey {
                format: fmt.clone(),
                identifier: identifier.clone(),
                selector: selector_key,
            };
            let pinned = if let Some(existing) = registry.pins().get(&acq_key) {
                existing
            } else {
                let ds_registry = ctx.extension::<DataSourceRegistry>()?;
                let data_source = ds_registry.get_data_source(&fmt)?;
                let schema =
                    ArrowSchema::new(columns.iter().map(|c| c.field()).collect::<Vec<_>>());
                let info = SourceInfo {
                    paths: location.into_iter().collect(),
                    lakehouse_table: None,
                    schema: Some(schema),
                    constraints: Default::default(),
                    partition_by: partition_by.into_iter().map(|p| p.column).collect(),
                    bucket_by: bucket_by.map(Into::into),
                    sort_order: sort_by.into_iter().map(Into::into).collect(),
                    options: vec![
                        OptionLayer::TablePropertyList { items: properties },
                        OptionLayer::OptionList { items: options },
                    ],
                    read_case_sensitive: config.case_sensitive,
                    snapshot_pins: None,
                };
                let table_source = data_source.create_source(&ctx.state(), info).await?;
                let provider = TableSourceScanAdapter::into_pinned_provider(table_source);
                let arrow_schema = provider.schema();
                let binding_key = ResourceBindingKey {
                    format: fmt,
                    identifier,
                    snapshot_version: None,
                };
                let pinned = PinnedSource {
                    binding_key,
                    provider,
                    arrow_schema,
                    snapshot_version: None,
                };
                registry.pins().get_or_insert(acq_key, pinned)
            };
            registry.register_source(scope_id, pinned.clone());
            build_external_description(&pinned)
        }
        TableKind::View { .. }
        | TableKind::TemporaryView { .. }
        | TableKind::GlobalTemporaryView { .. } => Err(PlanServiceError::Unsupported(
            "views and temporary views are not yet supported".to_string(),
        )),
    }
}

fn build_external_description(
    pinned: &PinnedSource,
) -> PlanServiceResult<ExternalSourceDescription> {
    let mut symbols = SymbolTable::new();
    let mut types: Vec<DataType> = Vec::new();
    let format_sym = symbols
        .intern_str(&pinned.binding_key.format)
        .map_err(sail_plan_backend::error::PlanBackendError::from)?;
    let identifier_sym = symbols
        .intern_str(&pinned.binding_key.identifier)
        .map_err(sail_plan_backend::error::PlanBackendError::from)?;
    let snapshot_version = match &pinned.snapshot_version {
        Some(v) => Some(
            symbols
                .intern_str(v)
                .map_err(sail_plan_backend::error::PlanBackendError::from)?,
        ),
        None => None,
    };
    let schema = schema_from_arrow(&mut symbols, &mut types, pinned.arrow_schema.as_ref())?;
    Ok(ExternalSourceDescription {
        symbols,
        types,
        key_format: format_sym,
        key_identifier: identifier_sym,
        schema,
        capabilities: SourceCapabilities::batch_default(),
        snapshot_version,
        snapshot_row_count_exact: None,
    })
}
