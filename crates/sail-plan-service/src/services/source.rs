// SPDX-License-Identifier: Apache-2.0

use std::io::Cursor;
use std::sync::Arc;

use arrow::ipc::reader::StreamReader;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source_as_provider;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner};
use datafusion::prelude::SessionContext;
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion_expr::{
    LogicalPlan, TableProviderFilterPushDown, TableScanBuilder, TableSource, UNNAMED_TABLE,
};
use sail_catalog::manager::CatalogManager;
use sail_common::spec;
use sail_common_datafusion::catalog::{TableKind, TableStatus};
use sail_common_datafusion::datasource::{DataSourceRegistry, OptionLayer, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_data_source::listing::planner::ListingPhysicalPlanner;
use sail_plan_analyzer::analysis::{
    ExternalSchemaDescription, ExternalSourceDescription, ExternalViewDescription,
    ResolvedSourcePayload,
};
use sail_plan_backend::arrow::schema_from_arrow;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::{
    FunctionKernels, PinnedScanProvider, PinnedSource, ResourceBindingKey, ResourceRegistry,
    SnapshotAcquisitionKey, TableProviderScanAdapter,
};
use sail_plan_core::graph::{CommandEffect, SourceCapabilities, SymbolTable};
use sail_plan_engine::runtime::{
    DecodedSourceOption, SnapshotLookupSelector, SourceLookupRequest, SourceLookupSyntax,
};
use sail_sql_analyzer::parser::parse_one_statement;
use sail_sql_analyzer::statement::from_ast_statement;

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::{TranslationAttachments, translate_plan};
use crate::services::command::resolve_command_action;

/// Resolves one `SourceLookupRequest`, pinning providers/local relations/command builders inside
/// `registry` under `scope_id`, and returns the portable `ResolvedSourcePayload`.
pub async fn resolve_source_request(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: &dyn FunctionKernels,
    attachments: &TranslationAttachments,
    registry: &mut ResourceRegistry,
    scope_id: u32,
    request: &SourceLookupRequest,
) -> PlanServiceResult<ResolvedSourcePayload> {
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
            ..
        } => {
            let format = match format {
                Some(format) => format.clone(),
                None => config.default_table_file_format.clone(),
            }
            .to_ascii_lowercase();
            let options = option_pairs(options);
            let desc = resolution
                .resolve_data_source_by_path(registry, format, paths.clone(), options)
                .await?;
            Ok(ResolvedSourcePayload::Table(desc))
        }
        SourceLookupSyntax::NamedTable { name, options } => {
            let options = option_pairs(options);

            // Check `<format>.<path>` syntax when `<format>` is a registered data source.
            if let [format_part, path_part] = name.as_slice() {
                let format = format_part.to_ascii_lowercase();
                if let Ok(data_source_registry) = context.extension::<DataSourceRegistry>()
                    && data_source_registry.get_data_source(&format).is_ok()
                {
                    let desc = resolution
                        .resolve_data_source_by_path(
                            registry,
                            format,
                            vec![path_part.clone()],
                            options,
                        )
                        .await?;
                    return Ok(ResolvedSourcePayload::Table(desc));
                }
            }

            resolution
                .resolve_named_table(registry, name.clone(), options)
                .await
        }
        SourceLookupSyntax::LocalRelation { binding_id } => {
            let payload = attachments.local_relations.get(binding_id).ok_or_else(|| {
                PlanServiceError::InvalidInput(format!(
                    "missing local relation payload for '{binding_id}'"
                ))
            })?;
            let (arrow_schema, batches) = decode_local_relation(payload)?;
            let exec =
                MemorySourceConfig::try_new_exec(&[batches], Arc::clone(&arrow_schema), None)?;
            registry.register_local_relation(binding_id.clone(), exec);
            let mut symbols = SymbolTable::new();
            let mut data_types = Vec::new();
            let schema = schema_from_arrow(&mut symbols, &mut data_types, arrow_schema.as_ref())?;
            Ok(ResolvedSourcePayload::Schema(ExternalSchemaDescription {
                symbols,
                data_types,
                schema,
                effect: CommandEffect::ReadOnly,
            }))
        }
        SourceLookupSyntax::CommandAction {
            kind: _,
            command,
            graph_snapshot,
        } => {
            let desc = resolve_command_action(
                context,
                config,
                kernels,
                attachments,
                registry,
                request.site.0,
                *command,
                graph_snapshot,
            )
            .await?;
            Ok(ResolvedSourcePayload::Schema(desc))
        }
        SourceLookupSyntax::TableFunction { name, .. } => {
            Err(PlanServiceError::Unsupported(format!(
                "table function {} is not yet supported in unified planner",
                name.join(".")
            )))
        }
        SourceLookupSyntax::DynamicTable { .. } => Err(PlanServiceError::Unsupported(
            "dynamic table identifiers are not yet supported".to_string(),
        )),
        SourceLookupSyntax::Extension { kind, .. } => Err(PlanServiceError::Unsupported(format!(
            "relation extension {kind} is not yet supported in unified planner"
        ))),
    }
}

fn decode_local_relation(
    payload: &crate::migration::LocalRelationPayload,
) -> PlanServiceResult<(Arc<arrow_schema::Schema>, Vec<RecordBatch>)> {
    if let Some(bytes) = &payload.data
        && !bytes.is_empty()
    {
        let reader = StreamReader::try_new(Cursor::new(bytes.as_slice()), None)
            .map_err(PlanBackendError::from)?;
        let schema = reader.schema();
        let mut batches = Vec::new();
        for batch in reader {
            batches.push(batch.map_err(PlanBackendError::from)?);
        }
        return Ok((schema, batches));
    }
    if let Some(spec_schema) = &payload.schema {
        let arrow_schema = spec_schema_to_arrow(spec_schema)?;
        return Ok((Arc::new(arrow_schema), Vec::new()));
    }
    Ok((Arc::new(arrow_schema::Schema::empty()), Vec::new()))
}

fn spec_schema_to_arrow(schema: &spec::Schema) -> PlanServiceResult<arrow_schema::Schema> {
    let fields = schema
        .fields
        .iter()
        .map(|f| {
            let dt = spec_data_type_to_arrow(&f.data_type)?;
            Ok(Arc::new(arrow_schema::Field::new(&f.name, dt, f.nullable)))
        })
        .collect::<PlanServiceResult<Vec<_>>>()?;
    Ok(arrow_schema::Schema::new(fields))
}

fn spec_data_type_to_arrow(dt: &spec::DataType) -> PlanServiceResult<arrow_schema::DataType> {
    match dt {
        spec::DataType::Null => Ok(arrow_schema::DataType::Null),
        spec::DataType::Boolean => Ok(arrow_schema::DataType::Boolean),
        spec::DataType::Int8 => Ok(arrow_schema::DataType::Int8),
        spec::DataType::Int16 => Ok(arrow_schema::DataType::Int16),
        spec::DataType::Int32 => Ok(arrow_schema::DataType::Int32),
        spec::DataType::Int64 => Ok(arrow_schema::DataType::Int64),
        spec::DataType::UInt8 => Ok(arrow_schema::DataType::UInt8),
        spec::DataType::UInt16 => Ok(arrow_schema::DataType::UInt16),
        spec::DataType::UInt32 => Ok(arrow_schema::DataType::UInt32),
        spec::DataType::UInt64 => Ok(arrow_schema::DataType::UInt64),
        spec::DataType::Float16 => Ok(arrow_schema::DataType::Float16),
        spec::DataType::Float32 => Ok(arrow_schema::DataType::Float32),
        spec::DataType::Float64 => Ok(arrow_schema::DataType::Float64),
        spec::DataType::Decimal128 { precision, scale } => {
            Ok(arrow_schema::DataType::Decimal128(*precision, *scale))
        }
        spec::DataType::Decimal256 { precision, scale } => {
            Ok(arrow_schema::DataType::Decimal256(*precision, *scale))
        }
        spec::DataType::Utf8 => Ok(arrow_schema::DataType::Utf8),
        spec::DataType::LargeUtf8 => Ok(arrow_schema::DataType::LargeUtf8),
        spec::DataType::Utf8View => Ok(arrow_schema::DataType::Utf8View),
        spec::DataType::Binary => Ok(arrow_schema::DataType::Binary),
        spec::DataType::LargeBinary => Ok(arrow_schema::DataType::LargeBinary),
        spec::DataType::BinaryView => Ok(arrow_schema::DataType::BinaryView),
        spec::DataType::FixedSizeBinary { size } => {
            Ok(arrow_schema::DataType::FixedSizeBinary(*size))
        }
        spec::DataType::Date32 => Ok(arrow_schema::DataType::Date32),
        spec::DataType::Date64 => Ok(arrow_schema::DataType::Date64),
        spec::DataType::Timestamp {
            time_unit,
            timestamp_type,
        } => {
            let unit = match time_unit {
                spec::TimeUnit::Second => arrow_schema::TimeUnit::Second,
                spec::TimeUnit::Millisecond => arrow_schema::TimeUnit::Millisecond,
                spec::TimeUnit::Microsecond => arrow_schema::TimeUnit::Microsecond,
                spec::TimeUnit::Nanosecond => arrow_schema::TimeUnit::Nanosecond,
            };
            let tz = match timestamp_type {
                spec::TimestampType::WithoutTimeZone => None,
                spec::TimestampType::Configured | spec::TimestampType::WithLocalTimeZone => {
                    Some(Arc::from("UTC"))
                }
            };
            Ok(arrow_schema::DataType::Timestamp(unit, tz))
        }
        spec::DataType::List {
            data_type,
            nullable,
        } => Ok(arrow_schema::DataType::List(Arc::new(
            arrow_schema::Field::new(
                spec::SAIL_LIST_FIELD_NAME,
                spec_data_type_to_arrow(data_type)?,
                *nullable,
            ),
        ))),
        spec::DataType::Struct { fields } => {
            let arrow_fields = fields
                .iter()
                .map(|f| {
                    Ok(Arc::new(arrow_schema::Field::new(
                        &f.name,
                        spec_data_type_to_arrow(&f.data_type)?,
                        f.nullable,
                    )))
                })
                .collect::<PlanServiceResult<Vec<_>>>()?;
            Ok(arrow_schema::DataType::Struct(arrow_fields.into()))
        }
        spec::DataType::Map {
            key_type,
            value_type,
            value_type_nullable,
            keys_sorted,
        } => {
            let entry = Arc::new(arrow_schema::Field::new(
                spec::SAIL_MAP_FIELD_NAME,
                arrow_schema::DataType::Struct(
                    vec![
                        Arc::new(arrow_schema::Field::new(
                            spec::SAIL_MAP_KEY_FIELD_NAME,
                            spec_data_type_to_arrow(key_type)?,
                            false,
                        )),
                        Arc::new(arrow_schema::Field::new(
                            spec::SAIL_MAP_VALUE_FIELD_NAME,
                            spec_data_type_to_arrow(value_type)?,
                            *value_type_nullable,
                        )),
                    ]
                    .into(),
                ),
                false,
            ));
            Ok(arrow_schema::DataType::Map(entry, *keys_sorted))
        }
        other => Err(PlanServiceError::Unsupported(format!(
            "local relation schema data type {other:?}"
        ))),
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
    ) -> PlanServiceResult<ResolvedSourcePayload> {
        let catalog_manager = self.context.extension::<CatalogManager>()?;
        let status = catalog_manager.get_table_or_view(&parts).await?;
        self.resolve_catalog_table_status(registry, status, options)
            .await
    }

    async fn resolve_catalog_table_status(
        &self,
        registry: &mut ResourceRegistry,
        status: TableStatus,
        options: Vec<(String, String)>,
    ) -> PlanServiceResult<ResolvedSourcePayload> {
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
                Ok(ResolvedSourcePayload::Table(build_external_description(
                    &pinned,
                )?))
            }
            TableKind::View {
                definition,
                columns,
                ..
            } => {
                let statement = parse_one_statement(&definition).map_err(|e| {
                    PlanServiceError::InvalidInput(format!(
                        "failed to parse view '{identifier}' SQL definition: {e}"
                    ))
                })?;
                let spec_plan = from_ast_statement(statement).map_err(|e| {
                    PlanServiceError::InvalidInput(format!(
                        "failed to analyze view '{identifier}' SQL AST: {e}"
                    ))
                })?;
                let (mut fragment, _) =
                    translate_plan(&spec_plan, self.config.next_plan_context())?;
                let alias = Some(
                    fragment
                        .intern_symbol(&status.name)
                        .map_err(PlanBackendError::from)?,
                );
                let column_names = columns
                    .iter()
                    .map(|c| {
                        fragment
                            .intern_symbol(&c.name)
                            .map_err(PlanBackendError::from)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(ResolvedSourcePayload::View(ExternalViewDescription {
                    fragment: Box::new(fragment),
                    alias,
                    column_names,
                }))
            }
            TableKind::TemporaryView { plan, .. } | TableKind::GlobalTemporaryView { plan, .. } => {
                let arrow_schema = plan.schema().inner().clone();
                let provider: Arc<dyn PinnedScanProvider> = Arc::new(LogicalPlanScanAdapter {
                    plan,
                    schema: Arc::clone(&arrow_schema),
                });
                let binding_key = ResourceBindingKey {
                    format: "temp_view".to_string(),
                    identifier,
                    snapshot_version: None,
                };
                let pinned = PinnedSource {
                    binding_key,
                    provider,
                    arrow_schema,
                    snapshot_version: None,
                };
                registry.register_source(self.scope_id, pinned.clone());
                Ok(ResolvedSourcePayload::Table(build_external_description(
                    &pinned,
                )?))
            }
        }
    }
}

struct LogicalPlanScanAdapter {
    plan: Arc<LogicalPlan>,
    schema: Arc<arrow_schema::Schema>,
}

#[async_trait]
impl PinnedScanProvider for LogicalPlanScanAdapter {
    fn schema(&self) -> Arc<arrow_schema::Schema> {
        Arc::clone(&self.schema)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&datafusion_expr::Expr],
    ) -> PlanBackendResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![
            TableProviderFilterPushDown::Unsupported;
            filters.len()
        ])
    }

    async fn scan(
        &self,
        state: &SessionState,
        projection: Option<&[usize]>,
        _filters: &[datafusion_expr::Expr],
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let mut plan = state.create_physical_plan(self.plan.as_ref()).await?;
        if let Some(indices) = projection {
            let schema = plan.schema();
            let exprs: Vec<_> = indices
                .iter()
                .map(|&idx| {
                    let f = schema.field(idx);
                    datafusion::physical_plan::projection::ProjectionExpr::new(
                        Arc::new(datafusion::physical_expr::expressions::Column::new(
                            f.name(),
                            idx,
                        )),
                        f.name().clone(),
                    )
                })
                .collect();
            plan = Arc::new(
                datafusion::physical_plan::projection::ProjectionExec::try_new(exprs, plan)?,
            );
        }
        Ok(plan)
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
        SnapshotLookupSelector::VersionExpression { expression, .. } => {
            format!("version_expr:{}", expression.0)
        }
        SnapshotLookupSelector::TimestampExpression { expression, .. } => {
            format!("timestamp_expr:{}", expression.0)
        }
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
