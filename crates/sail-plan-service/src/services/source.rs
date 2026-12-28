// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;

use arrow::ipc::reader::StreamReader;
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, Field, Fields, Schema};
use async_trait::async_trait;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source_as_provider;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use datafusion_expr::{TableProviderFilterPushDown, TableSource};
use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::{
    LakehouseResolvedTable, ResolveLakehouseTableRequest, TableAccessPurpose,
};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::CatalogProvider;
use sail_catalog::storage_credentials::begin_table_access_and_install_credentials;
use sail_catalog::utils::{quote_name_if_needed, split_fqn_table};
use sail_common::udf::PySparkUdfType;
use sail_common_datafusion::catalog::{
    LakehouseOperation, TableKind, TableStatus, TemporaryViewPlan, UnifiedViewCapturedSource,
};
use sail_common_datafusion::datasource::{DataSource, DataSourceRegistry, OptionLayer, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakerelation::{
    LakeRelation, LakeRelationAccess, LakeRelationProvider, LakeRelationResolution,
    LakeRelationTimeTravel,
};
use sail_common_datafusion::metadata::TYPE_METADATA_KEYS;
use sail_common_datafusion::variant::VARIANT_METADATA_MARKER_KEY;
use sail_plan_analyzer::analysis::{
    ExternalSchemaDescription, ExternalSourceDescription, ExternalViewDescription,
    ResolvedSourcePayload,
};
use sail_plan_backend::arrow::{schema_from_arrow, schema_to_arrow};
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::{
    FunctionKernels, LogicalPlanScanAdapter, PinnedScanProvider, PinnedSource, ResourceBindingKey,
    ResourceRegistry, SnapshotAcquisitionKey, TableProviderScanAdapter,
};
use sail_plan_core::graph::{
    CommandEffect, CommandKind, Empty, Origin, PlanGraph, PlanRoot, Project, Relation,
    RelationKind, SelectItem, SourceCapabilities, SymbolTable,
};
use sail_plan_engine::runtime::{
    DecodedSourceOption, SnapshotLookupSelector, SourceLookupRequest, SourceLookupSyntax,
};

use crate::config::ServicePlanConfig;
use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{
    CatalogLookupState, CatalogScopeHandle, EvaluationContext, ExtensionHandle, HostExtension,
    HostLocalRelation, HostTableUdf, HostUdfKind, PlanningOperation, SqlFrontend,
    parse_multipart_identifier,
};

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
            let cmd = command_fragment.command(command_id).ok_or_else(|| {
                PlanServiceError::InvalidInput(format!(
                    "missing command node {} in command fragment",
                    command_id.0
                ))
            })?;
            let desc = match &cmd.kind {
                CommandKind::Dml(_) => {
                    crate::services::dml::resolve_native_dml_command(
                        op,
                        command_fragment.as_ref(),
                        command_id,
                        scope_id,
                    )
                    .await?
                }
                CommandKind::Procedure(_) => {
                    crate::services::procedure::resolve_native_procedure_command(
                        op,
                        command_fragment.as_ref(),
                        command_id,
                        scope_id,
                    )
                    .await?
                }
                CommandKind::Session(_)
                | CommandKind::Catalog(_)
                | CommandKind::Write(_)
                | CommandKind::Maintenance(_) => {
                    crate::services::command::resolve_native_command(
                        op,
                        command_fragment.as_ref(),
                        origins,
                        command_id,
                        scope_id,
                    )
                    .await?
                }
                CommandKind::Explain { .. }
                | CommandKind::Noop
                | CommandKind::ShowString { .. }
                | CommandKind::HtmlString { .. } => {
                    return Err(PlanServiceError::InvalidInput(
                        "unexpected source lookup for non-site command".to_string(),
                    ));
                }
            };
            return Ok(ResolvedSourcePayload::Schema(desc));
        }
        SourceLookupSyntax::TableFunction {
            name,
            arguments,
            argument_names,
            ..
        } => {
            return resolve_table_function_source(
                op,
                scope_id,
                request.site.0,
                arguments.as_deref(),
                argument_names.as_slice(),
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
            if format == "iceberg" {
                if schema.is_some() {
                    return Err(PlanServiceError::Unsupported(
                        "iceberg does not support user specified schema".to_string(),
                    ));
                }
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
                    let name = parse_multipart_identifier(path)?;
                    return resolution
                        .resolve_named_table(
                            registry,
                            catalog_state,
                            origins,
                            request.origin,
                            name,
                            options,
                            Some(format.as_str()),
                        )
                        .await;
                }
            } else if !path_option.is_empty() {
                if paths.is_empty() {
                    paths.push(path_option[0].clone());
                }
                options.retain(|(k, _)| !k.eq_ignore_ascii_case("path"));
            }
            let explicit_schema = schema
                .as_ref()
                .map(|desc| schema_to_arrow(&desc.symbols, &desc.data_types, &desc.schema))
                .transpose()?;
            let desc = resolution
                .resolve_data_source_by_path(
                    registry,
                    catalog_state,
                    &request.metadata_references,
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
                let empty_provider: Arc<dyn PinnedScanProvider> =
                    Arc::new(TableProviderScanAdapter::new(Arc::new(
                        datafusion::datasource::empty::EmptyTable::new(Arc::clone(&schema)),
                    )));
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
                            &request.metadata_references,
                            format,
                            vec![path_part.clone()],
                            options,
                            None,
                        )
                        .await?;
                    return Ok(ResolvedSourcePayload::Table(desc));
                }
            }

            let evolved_target_override = catalog_state.take_dml_evolved_target_schema(name);
            let mut payload = resolution
                .resolve_named_table(
                    registry,
                    catalog_state,
                    origins,
                    request.origin,
                    name.clone(),
                    options,
                    None,
                )
                .await?;
            if let Some(evolved_schema) = evolved_target_override
                && let ResolvedSourcePayload::Table(ref mut desc) = payload
            {
                desc.schema = schema_from_arrow(
                    &mut desc.symbols,
                    &mut desc.data_types,
                    evolved_schema.as_ref(),
                )?;
            }
            Ok(payload)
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
                expression_target_schema: None,
                effect: CommandEffect::ReadOnly,
                requires_driver_handle: false,
            }))
        }
        SourceLookupSyntax::DynamicTable { .. } => Err(PlanServiceError::Unsupported(
            "dynamic table identifiers are not yet supported".to_string(),
        )),
        SourceLookupSyntax::Command { .. }
        | SourceLookupSyntax::TableFunction { .. }
        | SourceLookupSyntax::Extension { .. } => unreachable!(),
    }
}

async fn resolve_relation_extension(
    op: &mut PlanningOperation,
    scope_id: u32,
    site: u32,
    handle: ExtensionHandle,
    kind: &str,
) -> PlanServiceResult<ResolvedSourcePayload> {
    let ext = op
        .catalog_state
        .extension(handle)
        .ok_or_else(|| {
            PlanServiceError::Unsupported(format!(
                "relation extension {kind} is not yet supported in unified planner"
            ))
        })?
        .clone();
    match ext {
        HostExtension::CachedRemoteRelation { relation_id } => {
            let checkpoint_registry =
                op.context
                    .extension::<sail_cache::remote_checkpoint::RemoteCheckpointRegistry>()?;
            let descriptor = checkpoint_registry.get(&relation_id)?.ok_or_else(|| {
                PlanServiceError::InvalidInput(format!(
                    "remote checkpoint relation does not exist: {relation_id}"
                ))
            })?;
            let logical_schema = Arc::clone(&descriptor.logical_schema);
            let builder: Arc<dyn sail_plan_backend::registry::PinnedPlanBuilder> =
                Arc::new(RemoteCheckpointScanBuilder {
                    relation_id,
                    logical_schema: Arc::clone(&logical_schema),
                });
            op.registry.register_site_builder(scope_id, site, builder);
            let mut symbols = SymbolTable::new();
            let mut data_types = Vec::new();
            let schema = schema_from_arrow(&mut symbols, &mut data_types, logical_schema.as_ref())?;
            Ok(ResolvedSourcePayload::Schema(ExternalSchemaDescription {
                symbols,
                data_types,
                schema,
                expression_target_schema: None,
                effect: CommandEffect::ReadOnly,
                requires_driver_handle: false,
            }))
        }
        HostExtension::InlineUdtf(udtf) => {
            resolve_inline_udtf_extension(op, scope_id, site, &udtf).await
        }
        HostExtension::MapPartitions { udf } => {
            if udf.is_distinct {
                return Err(PlanServiceError::InvalidInput(
                    "distinct MapPartitions UDF".to_string(),
                ));
            }
            let HostUdfKind::Python {
                output_type,
                eval_type,
                command,
                python_version,
            } = udf.kind
            else {
                return Err(PlanServiceError::InvalidInput(
                    "MapPartitions requires a Python UDF".to_string(),
                ));
            };
            let output_schema = match output_type {
                arrow_schema::DataType::Struct(fields) => {
                    Arc::new(arrow_schema::Schema::new(fields))
                }
                _ => {
                    return Err(PlanServiceError::InvalidInput(
                        "MapPartitions UDF output type must be struct".to_string(),
                    ));
                }
            };
            let map_kind = match eval_type {
                PySparkUdfType::MapPandasIter => {
                    sail_python_udf::udf::pyspark_map_iter_udf::PySparkMapIterKind::Pandas
                }
                PySparkUdfType::MapArrowIter => {
                    sail_python_udf::udf::pyspark_map_iter_udf::PySparkMapIterKind::Arrow
                }
                _ => {
                    return Err(PlanServiceError::InvalidInput(
                        "only MapPandasIter or MapArrowIter UDF is supported in MapPartitions"
                            .to_string(),
                    ));
                }
            };
            let udf_config = Arc::clone(&op.config.pyspark_udf_config);
            let payload = sail_python_udf::cereal::pyspark_udf::PySparkUdfPayload::build(
                &python_version,
                &command,
                eval_type,
                &[0],
                &[],
                &[],
                &udf_config,
            )
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
            let builder: Arc<dyn sail_plan_backend::registry::PinnedPlanBuilder> =
                Arc::new(MapPartitionsBuilder {
                    kind: map_kind,
                    name: udf.function_name,
                    payload,
                    output_schema: Arc::clone(&output_schema),
                    config: udf_config,
                });
            op.registry.register_site_builder(scope_id, site, builder);
            let mut symbols = SymbolTable::new();
            let mut data_types = Vec::new();
            let schema = schema_from_arrow(&mut symbols, &mut data_types, output_schema.as_ref())?;
            Ok(ResolvedSourcePayload::Schema(ExternalSchemaDescription {
                symbols,
                data_types,
                schema,
                expression_target_schema: None,
                effect: CommandEffect::ReadOnly,
                requires_driver_handle: false,
            }))
        }
        HostExtension::Unsupported { kind } => Err(PlanServiceError::Unsupported(format!(
            "relation extension {kind} is not yet supported in unified planner"
        ))),
    }
}

struct MapPartitionsBuilder {
    kind: sail_python_udf::udf::pyspark_map_iter_udf::PySparkMapIterKind,
    name: String,
    payload: Vec<u8>,
    output_schema: Arc<arrow_schema::Schema>,
    config: Arc<sail_python_udf::config::PySparkUdfConfig>,
}

#[async_trait]
impl sail_plan_backend::registry::PinnedPlanBuilder for MapPartitionsBuilder {
    async fn build(
        &self,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let Some(input) = inputs.into_iter().next() else {
            return Err(PlanBackendError::Admission(
                "MapPartitions requires one input plan".to_string(),
            ));
        };
        let input_names: Vec<String> = input
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let udf = sail_python_udf::udf::pyspark_map_iter_udf::PySparkMapIterUDF::new(
            self.kind,
            self.name.clone(),
            self.payload.clone(),
            input_names,
            Arc::clone(&self.output_schema),
            Arc::clone(&self.config),
        );
        Ok(Arc::new(
            sail_physical_plan::map_partitions::MapPartitionsExec::new(
                input,
                Arc::new(udf),
                Arc::clone(&self.output_schema),
            ),
        ))
    }
}

struct RemoteCheckpointScanBuilder {
    relation_id: String,
    logical_schema: Arc<arrow_schema::Schema>,
}

#[async_trait]
impl sail_plan_backend::registry::PinnedPlanBuilder for RemoteCheckpointScanBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        use arrow::record_batch::RecordBatchOptions;
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::physical_plan::{
            FileGroup, FileScanConfigBuilder, ParquetSource,
        };
        use datafusion::datasource::source::{DataSource as _, DataSourceExec};
        use datafusion::datasource::table_schema::TableSchema;
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
        use datafusion::physical_plan::Partitioning;
        use datafusion::physical_plan::projection::{ProjectionExpr, ProjectionExprs};
        use datafusion_common::config::TableParquetOptions;
        use datafusion_common::stats::Precision;
        use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
        use datafusion_common::{DataFusionError, Statistics};
        use sail_cache::remote_checkpoint::RemoteCheckpointRegistry;
        use sail_physical_plan::remote_checkpoint::CheckpointDataSource;

        let checkpoint_registry = state.extension::<RemoteCheckpointRegistry>()?;
        let descriptor = checkpoint_registry.get(&self.relation_id)?.ok_or_else(|| {
            DataFusionError::Plan(format!(
                "checkpoint relation is not available: {}",
                self.relation_id
            ))
        })?;
        let remap_expr = |expr: Arc<dyn PhysicalExpr>,
                          schema: &arrow_schema::Schema|
         -> datafusion_common::Result<Arc<dyn PhysicalExpr>> {
            expr.transform_down(|node| {
                let Some(col) = node.downcast_ref::<Column>() else {
                    return Ok(Transformed::no(node));
                };
                let field = schema.fields().get(col.index()).ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "checkpoint column {} out of bounds",
                        col.index()
                    ))
                })?;
                Ok(Transformed::yes(
                    Arc::new(Column::new(field.name(), col.index())) as Arc<dyn PhysicalExpr>,
                ))
            })
            .data()
        };
        let remap_ordering = |ordering: &LexOrdering,
                              schema: &arrow_schema::Schema|
         -> datafusion_common::Result<LexOrdering> {
            let exprs = ordering
                .iter()
                .map(|sort| {
                    Ok(PhysicalSortExpr::new(
                        remap_expr(Arc::clone(&sort.expr), schema)?,
                        sort.options,
                    ))
                })
                .collect::<datafusion_common::Result<Vec<_>>>()?;
            LexOrdering::new(exprs)
                .ok_or_else(|| DataFusionError::Internal("empty checkpoint ordering".to_string()))
        };
        let output_partitioning = match &descriptor.output_partitioning {
            Partitioning::RoundRobinBatch(n) => Partitioning::RoundRobinBatch(*n),
            Partitioning::Hash(exprs, n) => Partitioning::Hash(
                exprs
                    .iter()
                    .map(|e| remap_expr(Arc::clone(e), self.logical_schema.as_ref()))
                    .collect::<datafusion_common::Result<Vec<_>>>()?,
                *n,
            ),
            Partitioning::Range(range) => {
                Partitioning::Range(datafusion::physical_plan::RangePartitioning::try_new(
                    remap_ordering(range.ordering(), self.logical_schema.as_ref())?,
                    range.split_points().to_vec(),
                )?)
            }
            Partitioning::UnknownPartitioning(n) => Partitioning::UnknownPartitioning(*n),
        };
        let storage_output_ordering = descriptor
            .output_ordering
            .as_ref()
            .map(|o| remap_ordering(o, descriptor.storage_schema.as_ref()))
            .transpose()?;

        if descriptor.storage_schema.fields().is_empty() {
            let partitions = descriptor
                .partitions
                .iter()
                .map(|partition| {
                    let row_count = usize::try_from(partition.row_count).map_err(|_| {
                        DataFusionError::Plan("checkpoint row count is too large".to_string())
                    })?;
                    let batch = RecordBatch::try_new_with_options(
                        Arc::clone(&descriptor.storage_schema),
                        vec![],
                        &RecordBatchOptions::new().with_row_count(Some(row_count)),
                    )?;
                    Ok(vec![batch])
                })
                .collect::<datafusion_common::Result<Vec<_>>>()?;
            let source = MemorySourceConfig::try_new(
                &partitions,
                Arc::clone(&descriptor.storage_schema),
                None,
            )?
            .try_with_sort_information(storage_output_ordering.into_iter().collect())?;
            return Ok(Arc::new(DataSourceExec::new(Arc::new(
                CheckpointDataSource::new(Arc::new(source), output_partitioning),
            ))));
        }

        let parquet_options = TableParquetOptions {
            global: state.config_options().execution.parquet.clone(),
            ..Default::default()
        };
        let source = ParquetSource::new(TableSchema::from(Arc::clone(&descriptor.storage_schema)))
            .with_table_parquet_options(parquet_options);
        let file_groups = descriptor
            .partitions
            .iter()
            .map(|partition| {
                let files = partition
                    .file
                    .as_ref()
                    .map(|file| {
                        let mut statistics =
                            Statistics::new_unknown(descriptor.storage_schema.as_ref());
                        statistics.num_rows = Precision::Exact(
                            usize::try_from(partition.row_count).map_err(|_| {
                                DataFusionError::Plan(
                                    "checkpoint row count is too large".to_string(),
                                )
                            })?,
                        );
                        Ok(PartitionedFile::new(file.location.to_string(), file.size)
                            .with_statistics(Arc::new(statistics)))
                    })
                    .into_iter()
                    .collect::<datafusion_common::Result<Vec<_>>>()?;
                Ok(FileGroup::new(files))
            })
            .collect::<datafusion_common::Result<Vec<_>>>()?;
        let total_rows = descriptor
            .partitions
            .iter()
            .try_fold(0_u64, |total, p| total.checked_add(p.row_count))
            .ok_or_else(|| DataFusionError::Plan("checkpoint row count overflow".to_string()))?;
        let mut statistics = Statistics::new_unknown(descriptor.storage_schema.as_ref());
        statistics.num_rows =
            Precision::Exact(usize::try_from(total_rows).map_err(|_| {
                DataFusionError::Plan("checkpoint row count is too large".to_string())
            })?);
        let scan =
            FileScanConfigBuilder::new(descriptor.object_store_url.clone(), Arc::new(source))
                .with_file_groups(file_groups)
                .with_statistics(statistics)
                .with_output_ordering(storage_output_ordering.into_iter().collect())
                .with_preserve_order(true)
                .build();
        let projection = descriptor
            .storage_schema
            .fields()
            .iter()
            .zip(self.logical_schema.fields())
            .enumerate()
            .map(|(index, (storage, logical))| {
                ProjectionExpr::new(
                    Arc::new(Column::new(storage.name(), index)) as Arc<dyn PhysicalExpr>,
                    logical.name(),
                )
            })
            .collect::<ProjectionExprs>();
        let projected_source =
            scan.try_swapping_with_projection(&projection)?
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "checkpoint Parquet source rejected its column projection".to_string(),
                    )
                })?;
        Ok(Arc::new(DataSourceExec::new(Arc::new(
            CheckpointDataSource::new(projected_source, output_partitioning),
        ))))
    }
}

async fn resolve_inline_udtf_extension(
    op: &mut PlanningOperation,
    scope_id: u32,
    site: u32,
    udtf: &HostTableUdf,
) -> PlanServiceResult<ResolvedSourcePayload> {
    use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
    use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
    use datafusion_common::ScalarValue;
    use sail_common_datafusion::udf::StreamUDF;
    use sail_plan_backend::kernel::build_physical_expression;
    use sail_python_udf::cereal::pyspark_udtf::PySparkUdtfPayload;
    use sail_python_udf::get_udf_name;
    use sail_python_udf::udf::pyspark_udtf::{PySparkUDTF, PySparkUdtfKind};

    let kind = match udtf.eval_type {
        PySparkUdfType::Table => PySparkUdtfKind::Table,
        PySparkUdfType::ArrowTable | PySparkUdfType::ArrowUdtf => PySparkUdtfKind::ArrowTable,
        _ => {
            return Err(PlanServiceError::InvalidInput(format!(
                "unsupported PySpark UDTF eval type: {:?}",
                udtf.eval_type
            )));
        }
    };

    let kwargs: Vec<Option<String>> = udtf.argument_names.clone();
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let needs_literal_probes = udtf.return_type.is_none();

    let arg_count = udtf.arguments.as_ref().map_or(0, |f| f.roots.len());
    let mut physical_args = Vec::with_capacity(arg_count);
    let mut input_names = Vec::with_capacity(arg_count);
    let mut input_types = Vec::with_capacity(arg_count);
    let mut arg_literals: Vec<Option<ScalarValue>> = Vec::with_capacity(arg_count);
    if let Some(arg_frag) = &udtf.arguments
        && !arg_frag.roots.is_empty()
    {
        let mut arg_op = op.child();
        let mut proj_graph = PlanGraph::from_empty(arg_op.plan_context(), false, Origin::none());
        let empty_id = proj_graph
            .add_relation_detached(Relation::new(
                RelationKind::Empty(Empty {
                    produce_one_row: true,
                }),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?;
        let imported = proj_graph
            .import_expression_fragment(arg_frag, &[], None)
            .map_err(PlanBackendError::from)?;
        let items: Vec<SelectItem> = imported
            .into_iter()
            .map(|expression| SelectItem::Expression {
                expression,
                alias: None,
                metadata: None,
            })
            .collect();
        let proj_id = proj_graph
            .add_relation_detached(Relation::new(
                RelationKind::Project(Project {
                    input: empty_id,
                    items,
                }),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?;
        proj_graph
            .set_relation_root(proj_id)
            .map_err(PlanBackendError::from)?;

        let analyzed = Box::pin(crate::compile::analyze(&mut arg_op, proj_graph)).await?;
        let graph = analyzed.graph();
        let PlanRoot::Relation(root) = graph.root() else {
            return Err(PlanServiceError::InvalidInput(
                "invalid UDTF argument plan".to_string(),
            ));
        };
        let Some(rel) = graph.relation(root) else {
            return Err(PlanServiceError::InvalidInput(
                "invalid UDTF argument relation".to_string(),
            ));
        };
        let RelationKind::Project(proj) = &rel.kind else {
            return Err(PlanServiceError::InvalidInput(
                "invalid UDTF argument projection".to_string(),
            ));
        };
        for (idx, item) in proj.items.iter().enumerate() {
            let SelectItem::Expression {
                expression, alias, ..
            } = item
            else {
                return Err(PlanServiceError::InvalidInput(
                    "invalid UDTF argument item".to_string(),
                ));
            };
            let phys = build_physical_expression(
                graph,
                *expression,
                &empty_schema,
                arg_op.kernels.as_ref(),
                &arg_op.registry,
            )?;
            let dt = phys
                .data_type(empty_schema.as_ref())
                .map_err(PlanBackendError::from)?;
            let name = alias
                .and_then(|sym| graph.symbols().get(sym))
                .map(ToString::to_string)
                .unwrap_or_else(|| format!("arg_{idx}"));
            let lit = if needs_literal_probes {
                match crate::services::function::evaluate_constant_expression(
                    graph,
                    *expression,
                    arg_op.kernels.as_ref(),
                    &arg_op.registry,
                ) {
                    crate::services::function::ConstantEvalOutcome::Value(s) => Some(s),
                    crate::services::function::ConstantEvalOutcome::NotFoldable => None,
                    crate::services::function::ConstantEvalOutcome::Error(err) => {
                        return Err(err);
                    }
                }
            } else {
                None
            };
            physical_args.push(phys);
            input_names.push(name);
            input_types.push(dt);
            arg_literals.push(lit);
        }
    }

    let udf_config = Arc::clone(&op.config.pyspark_udf_config);
    let resolved_return_type = match &udtf.return_type {
        Some(rt) => rt.clone(),
        None => {
            let argument_is_tables = vec![false; input_types.len()];
            PySparkUdtfPayload::analyze(
                &udtf.python_version,
                &udtf.command,
                udtf.eval_type,
                &input_types,
                &arg_literals,
                &kwargs,
                &argument_is_tables,
                udf_config.arrow_use_large_var_types,
            )
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?
        }
    };
    let payload = PySparkUdtfPayload::build(
        &udtf.python_version,
        &udtf.command,
        udtf.eval_type,
        input_types.len(),
        &input_types,
        0,
        &kwargs,
        &resolved_return_type,
        &udf_config,
    )
    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
    let udtf_exec = PySparkUDTF::try_new(
        kind,
        get_udf_name(&udtf.function_name, &payload),
        payload,
        input_names.clone(),
        input_types,
        0,
        resolved_return_type,
        None,
        udtf.deterministic,
        udf_config,
    )
    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
    let output_schema = udtf_exec.output_schema();

    let base: Arc<dyn ExecutionPlan> = Arc::new(PlaceholderRowExec::new(empty_schema));
    let input_plan: Arc<dyn ExecutionPlan> = if physical_args.is_empty() {
        base
    } else {
        let proj_exprs: Vec<ProjectionExpr> = physical_args
            .into_iter()
            .zip(input_names)
            .map(|(expr, name)| ProjectionExpr::new(expr, name))
            .collect();
        Arc::new(ProjectionExec::try_new(proj_exprs, base).map_err(PlanBackendError::from)?)
    };
    let map_exec: Arc<dyn ExecutionPlan> =
        Arc::new(sail_physical_plan::map_partitions::MapPartitionsExec::new(
            input_plan,
            Arc::new(udtf_exec),
            Arc::clone(&output_schema),
        ));
    op.registry.register_site_builder(
        scope_id,
        site,
        Arc::new(PrebuiltExecutionPlanBuilder { plan: map_exec }),
    );
    let mut symbols = SymbolTable::new();
    let mut data_types = Vec::new();
    let schema = schema_from_arrow(&mut symbols, &mut data_types, output_schema.as_ref())?;
    Ok(ResolvedSourcePayload::Schema(ExternalSchemaDescription {
        symbols,
        data_types,
        schema,
        expression_target_schema: None,
        effect: CommandEffect::ReadOnly,
        requires_driver_handle: false,
    }))
}

struct PrebuiltExecutionPlanBuilder {
    plan: Arc<dyn ExecutionPlan>,
}

#[async_trait]
impl sail_plan_backend::registry::PinnedPlanBuilder for PrebuiltExecutionPlanBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::clone(&self.plan))
    }
}

fn decode_local_relation(
    payload: &HostLocalRelation,
) -> PlanServiceResult<(Arc<arrow_schema::Schema>, Vec<RecordBatch>)> {
    let mut ipc_schema: Option<Arc<arrow_schema::Schema>> = None;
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
                sail_common_datafusion::array::record_batch::cast_record_batch_positionally(
                    batch,
                    Arc::clone(target_schema),
                )
                .map_err(PlanBackendError::from)
            })
            .collect::<Result<Vec<_>, _>>()?;
        return Ok((Arc::clone(target_schema), cast_batches));
    }
    if let Some(schema) = ipc_schema {
        return Ok((schema, batches));
    }
    Ok((Arc::new(arrow_schema::Schema::empty()), Vec::new()))
}

fn looks_like_url(path: &str) -> bool {
    path.split_once("://").is_some_and(|(scheme, _)| {
        scheme.len() > 1
            && scheme
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
    })
}

struct SourceResolutionContext<'a> {
    context: &'a SessionContext,
    config: &'a ServicePlanConfig,
    eval_context: &'a EvaluationContext,
    kernels: Arc<dyn FunctionKernels>,
    sql_frontend: Option<Arc<dyn SqlFrontend>>,
    scope_id: u32,
    selector_key: String,
    selector: &'a SnapshotLookupSelector,
    metadata_references: &'a [Vec<String>],
}

impl SourceResolutionContext<'_> {
    async fn selector_options(
        &self,
        format: &str,
        catalog_state: &CatalogLookupState,
    ) -> PlanServiceResult<Vec<(String, String)>> {
        let is_iceberg = format.eq_ignore_ascii_case("iceberg");
        match self.selector {
            SnapshotLookupSelector::Latest => Ok(Vec::new()),
            SnapshotLookupSelector::Version(version) => {
                let key = if is_iceberg {
                    "snapshotId"
                } else {
                    "versionAsOf"
                };
                Ok(vec![(key.to_string(), version.to_string())])
            }
            SnapshotLookupSelector::TimestampMicroseconds(micros) => {
                let seconds = micros.div_euclid(1_000_000);
                let nanos = (micros.rem_euclid(1_000_000) * 1_000) as u32;
                let dt = chrono::DateTime::from_timestamp(seconds, nanos).ok_or_else(|| {
                    PlanServiceError::InvalidInput(format!(
                        "invalid time travel timestamp: {micros}"
                    ))
                })?;
                Ok(vec![(
                    "timestampAsOf".to_string(),
                    dt.to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
                )])
            }
            SnapshotLookupSelector::BranchOrTag(reference) => {
                let key = if is_iceberg { "ref" } else { "versionAsOf" };
                Ok(vec![(key.to_string(), reference.clone())])
            }
            SnapshotLookupSelector::VersionExpression { fragment, .. } => {
                let scalar = self
                    .evaluate_temporal_fragment(fragment, false, catalog_state)
                    .await?;
                match scalar {
                    datafusion_common::ScalarValue::Int64(Some(v)) => Ok(vec![(
                        if is_iceberg {
                            "snapshotId"
                        } else {
                            "versionAsOf"
                        }
                        .to_string(),
                        v.to_string(),
                    )]),
                    datafusion_common::ScalarValue::Int32(Some(v)) => Ok(vec![(
                        if is_iceberg {
                            "snapshotId"
                        } else {
                            "versionAsOf"
                        }
                        .to_string(),
                        v.to_string(),
                    )]),
                    datafusion_common::ScalarValue::Int16(Some(v)) => Ok(vec![(
                        if is_iceberg {
                            "snapshotId"
                        } else {
                            "versionAsOf"
                        }
                        .to_string(),
                        v.to_string(),
                    )]),
                    datafusion_common::ScalarValue::Int8(Some(v)) => Ok(vec![(
                        if is_iceberg {
                            "snapshotId"
                        } else {
                            "versionAsOf"
                        }
                        .to_string(),
                        v.to_string(),
                    )]),
                    datafusion_common::ScalarValue::Utf8(Some(s))
                    | datafusion_common::ScalarValue::LargeUtf8(Some(s))
                    | datafusion_common::ScalarValue::Utf8View(Some(s)) => {
                        let key = if is_iceberg { "ref" } else { "versionAsOf" };
                        Ok(vec![(key.to_string(), s)])
                    }
                    other => Err(PlanServiceError::InvalidInput(format!(
                        "invalid time travel version value: {other}"
                    ))),
                }
            }
            SnapshotLookupSelector::TimestampExpression { fragment, .. } => {
                let scalar = self
                    .evaluate_temporal_fragment(fragment, true, catalog_state)
                    .await?;
                match scalar {
                    datafusion_common::ScalarValue::TimestampMicrosecond(Some(micros), _) => {
                        let seconds = micros.div_euclid(1_000_000);
                        let nanos = (micros.rem_euclid(1_000_000) * 1_000) as u32;
                        let dt =
                            chrono::DateTime::from_timestamp(seconds, nanos).ok_or_else(|| {
                                PlanServiceError::InvalidInput(format!(
                                    "invalid time travel timestamp: {micros}"
                                ))
                            })?;
                        Ok(vec![(
                            "timestampAsOf".to_string(),
                            dt.to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
                        )])
                    }
                    datafusion_common::ScalarValue::Utf8(Some(s))
                    | datafusion_common::ScalarValue::LargeUtf8(Some(s))
                    | datafusion_common::ScalarValue::Utf8View(Some(s)) => {
                        Ok(vec![("timestampAsOf".to_string(), s)])
                    }
                    other => Err(PlanServiceError::InvalidInput(format!(
                        "invalid time travel timestamp value: {other}"
                    ))),
                }
            }
        }
    }

    async fn evaluate_temporal_fragment(
        &self,
        fragment: &sail_plan_core::graph::ExpressionFragment,
        cast_to_timestamp: bool,
        catalog_state: &CatalogLookupState,
    ) -> PlanServiceResult<datafusion_common::ScalarValue> {
        use sail_plan_core::graph::{
            CastExpression, CastNaming, DataType, Expression, ExpressionKind, PlanRoot,
            RelationKind, SelectItem, TimeUnit, TimestampZone,
        };

        let mut eval_graph = fragment.to_eval_graph().map_err(PlanBackendError::from)?;
        if cast_to_timestamp
            && let PlanRoot::Relation(root_id) = eval_graph.root()
            && let Some(RelationKind::Project(proj)) =
                eval_graph.relation(root_id).map(|r| &r.kind).cloned()
            && let Some(SelectItem::Expression {
                expression,
                alias,
                metadata,
            }) = proj.items.first().cloned()
        {
            let origin = eval_graph
                .expression(expression)
                .map(|e| e.origin)
                .unwrap_or(sail_plan_core::graph::Origin::none());
            let target_type = eval_graph
                .add_data_type(DataType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    zone: TimestampZone::Local,
                })
                .map_err(PlanBackendError::from)?;
            let cast_expr = eval_graph
                .add_expression(Expression::new(
                    ExpressionKind::Cast(CastExpression {
                        expression,
                        target_type,
                        naming: CastNaming::Cast,
                        is_try: false,
                    }),
                    origin,
                ))
                .map_err(PlanBackendError::from)?;
            if let Some(rel) = eval_graph.relation_mut(root_id)
                && let RelationKind::Project(p) = &mut rel.kind
            {
                p.items = vec![SelectItem::Expression {
                    expression: cast_expr,
                    alias,
                    metadata,
                }];
            }
        }
        let mut child_eval = self.eval_context.clone();
        child_eval.operation_id = crate::config::next_operation_id();
        eval_graph.set_operation_id(child_eval.operation_id);
        let mut child_op = PlanningOperation::with_snapshot(
            self.context,
            self.config,
            Arc::clone(&self.kernels),
            child_eval,
            catalog_state.clone(),
            self.sql_frontend.clone(),
        );
        let analyzed = Box::pin(crate::compile::analyze(&mut child_op, eval_graph)).await?;
        let analyzed_graph = analyzed.graph();
        let PlanRoot::Relation(analyzed_root) = analyzed_graph.root() else {
            return Err(PlanServiceError::InvalidInput(
                "time travel expression produced invalid plan".to_string(),
            ));
        };
        let Some(RelationKind::Project(proj)) =
            analyzed_graph.relation(analyzed_root).map(|r| &r.kind)
        else {
            return Err(PlanServiceError::InvalidInput(
                "time travel expression produced invalid projection".to_string(),
            ));
        };
        let Some(SelectItem::Expression { expression, .. }) = proj.items.first() else {
            return Err(PlanServiceError::InvalidInput(
                "time travel expression produced no value".to_string(),
            ));
        };
        match crate::services::function::evaluate_constant_expression(
            analyzed_graph,
            *expression,
            child_op.kernels.as_ref(),
            &child_op.registry,
        ) {
            crate::services::function::ConstantEvalOutcome::Value(scalar) => Ok(scalar),
            crate::services::function::ConstantEvalOutcome::NotFoldable => {
                Err(PlanServiceError::InvalidInput(
                    "time travel expression must be a foldable constant".to_string(),
                ))
            }
            crate::services::function::ConstantEvalOutcome::Error(err) => Err(err),
        }
    }

    async fn resolve_data_source_by_path(
        &self,
        registry: &mut ResourceRegistry,
        catalog_state: &CatalogLookupState,
        metadata_references: &[Vec<String>],
        format: String,
        paths: Vec<String>,
        mut options: Vec<(String, String)>,
        explicit_schema: Option<arrow_schema::Schema>,
    ) -> PlanServiceResult<ExternalSourceDescription> {
        let selector_opts = self.selector_options(&format, catalog_state).await?;
        let temporal_tag = format_temporal_selector_tag(&selector_opts);
        options.extend(selector_opts);
        let identifier = paths.join(",");
        let meta_tag = metadata_selector_tag(metadata_references);
        let has_explicit_schema = explicit_schema.is_some();
        let acquisition_key = SnapshotAcquisitionKey {
            format: format.clone(),
            identifier: identifier.clone(),
            selector: format!("{}{temporal_tag}{meta_tag}", self.selector_key),
        };

        let mut hidden_columns = Vec::new();
        let pinned = if metadata_references.is_empty()
            && !has_explicit_schema
            && let Some(existing) = registry.pins().get(&acquisition_key)
        {
            existing
        } else {
            let data_source_registry = self.context.extension::<DataSourceRegistry>()?;
            let data_source = data_source_registry.get_data_source(&format)?;
            let source_info = SourceInfo {
                paths,
                lakehouse_table: None,
                schema: explicit_schema,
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
            let (table_source, added_hidden) = apply_hidden_metadata_columns(
                data_source_registry.as_ref(),
                table_source,
                metadata_references,
                self.config.case_sensitive,
            )?;
            hidden_columns = added_hidden;
            let provider =
                DataSourceScanAdapter::into_pinned_provider(Arc::clone(&data_source), table_source);
            let arrow_schema = provider.schema();
            let snapshot_version = (!temporal_tag.is_empty() || self.selector_key != "latest")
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
            if hidden_columns.is_empty() && !has_explicit_schema {
                registry.pins().get_or_insert(acquisition_key, pinned)
            } else {
                pinned
            }
        };

        registry.register_source(self.scope_id, pinned.clone());
        build_external_description_with_hidden(&pinned, &hidden_columns)
    }

    async fn lookup_catalog_object(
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

    async fn resolve_named_table(
        &self,
        registry: &mut ResourceRegistry,
        catalog_state: &mut CatalogLookupState,
        origins: &mut OriginMap,
        parent_origin: Origin,
        parts: Vec<String>,
        options: Vec<(String, String)>,
        format_required: Option<&str>,
    ) -> PlanServiceResult<ResolvedSourcePayload> {
        let catalog_manager = self.context.extension::<CatalogManager>()?;
        let catalog_tables_only = format_required.is_some();
        let lookup = Self::lookup_catalog_object(
            &catalog_manager,
            self.eval_context,
            catalog_state,
            &parts,
            catalog_tables_only,
        )
        .await;
        let ((status, resolved), lake_relation) = match lookup {
            Ok(found) => (found, None),
            Err(error @ CatalogError::NotFound(_, _))
            | Err(error @ CatalogError::NotSupported(_))
            | Err(error @ CatalogError::InvalidNamespace(_)) => {
                let Some((candidate_name, base_parts)) = parts.split_last() else {
                    return Err(error.into());
                };
                if base_parts.is_empty() {
                    return Err(error.into());
                }
                let base_lookup = match Self::lookup_catalog_object(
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
        if let Some(required) = format_required {
            match &status.kind {
                TableKind::Table { format, .. } if format.eq_ignore_ascii_case(required) => {}
                _ => return Err(not_format_table_error(&parts.join("."), required)),
            }
        }
        self.resolve_catalog_table_status(
            registry,
            catalog_state,
            origins,
            parent_origin,
            status,
            resolved,
            lake_relation,
            options,
        )
        .await
    }

    #[expect(clippy::too_many_arguments)]
    async fn resolve_catalog_table_status(
        &self,
        registry: &mut ResourceRegistry,
        catalog_state: &mut CatalogLookupState,
        origins: &mut OriginMap,
        parent_origin: Origin,
        status: TableStatus,
        resolved: Option<LakehouseResolvedTable>,
        lake_relation: Option<(Arc<dyn LakeRelationProvider>, LakeRelation)>,
        options: Vec<(String, String)>,
    ) -> PlanServiceResult<ResolvedSourcePayload> {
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
                    let schema = arrow_schema::Schema::new(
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
            } => {
                let frontend = self.sql_frontend.as_deref().ok_or_else(|| {
                    PlanServiceError::Unsupported(format!(
                        "view '{identifier}' SQL resolution requires a SqlFrontend attached to PlanningOperation"
                    ))
                })?;
                let (mut fragment, view_origins) = frontend.translate_sql_query(
                    &definition,
                    self.config.plan_context_with(
                        self.eval_context.operation_id,
                        self.eval_context.operation_timestamp_microseconds,
                    ),
                    catalog_state,
                )?;
                let mut scope_stack = origins
                    .get(parent_origin)
                    .map(|entry| entry.scope_stack.clone())
                    .unwrap_or_default();
                scope_stack.push(format!("view:{identifier}"));
                let offset = origins.merge_with_scopes(&view_origins, &scope_stack);
                let fallback = origins.record_detailed(
                    format!("view {identifier}"),
                    None,
                    Some(identifier.clone()),
                    scope_stack,
                );
                fragment.remap_origins(offset, fallback);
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
                let view_identity = Some(
                    fragment
                        .intern_symbol(&format!("view:{}", identifier.to_ascii_lowercase()))
                        .map_err(PlanBackendError::from)?,
                );
                Ok(ResolvedSourcePayload::View(ExternalViewDescription {
                    fragment: Box::new(fragment),
                    alias,
                    column_names,
                    view_identity,
                }))
            }
            TableKind::TemporaryView { plan, columns, .. }
            | TableKind::GlobalTemporaryView { plan, columns, .. } => {
                if let Some(provider) = plan.as_table_provider() {
                    let adapter: Arc<dyn PinnedScanProvider> =
                        Arc::new(TableProviderScanAdapter::new(Arc::clone(provider)));
                    let arrow_schema = adapter.schema();
                    let binding_key = ResourceBindingKey {
                        format: "system".to_string(),
                        identifier: identifier.clone(),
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
                if let Some(logical) = plan.as_logical() {
                    let adapter: Arc<dyn PinnedScanProvider> =
                        Arc::new(LogicalPlanScanAdapter::new(Arc::clone(logical)));
                    let arrow_schema = adapter.schema();
                    let binding_key = ResourceBindingKey {
                        format: "view".to_string(),
                        identifier: identifier.clone(),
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
                let Some((definition, _, captured_sources)) = plan.as_unified() else {
                    return Err(PlanServiceError::Unsupported(format!(
                        "temporary view '{identifier}' was not created by the unified planner"
                    )));
                };
                let Some(stored_view) =
                    definition.downcast_ref::<crate::operation::StoredUnifiedView>()
                else {
                    return Err(PlanServiceError::Unsupported(format!(
                        "temporary view '{identifier}' has incompatible unified view payload"
                    )));
                };
                let stored_view = stored_view.clone();
                let captured_sources = captured_sources.to_vec();
                let view_display =
                    quote_names(status.database.iter().chain(std::iter::once(&status.name)));
                let catalog_manager = self.context.extension::<CatalogManager>()?;
                for captured in &captured_sources {
                    if let Some(any_provider) = &captured.session_catalog
                        && let Some(provider) =
                            any_provider.downcast_ref::<Arc<dyn CatalogProvider>>()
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
                scope_stack.push(format!("view:{identifier}"));
                let fallback = origins.record_detailed(
                    format!("view {identifier}"),
                    None,
                    Some(identifier.clone()),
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
        }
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
            let (table_status, resolved) = Self::lookup_catalog_object(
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
                let data_source = data_source_registry.get_data_source(&format)?;
                let catalog_schema = Schema::new(
                    columns
                        .iter()
                        .map(|column| column.field())
                        .collect::<Vec<_>>(),
                );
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
                let source_info = SourceInfo {
                    paths: location.into_iter().collect(),
                    lakehouse_table,
                    schema: Some(catalog_schema),
                    constraints: Default::default(),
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
                    snapshot_pins: None,
                };
                let table_source = data_source
                    .create_source(&self.context.state(), source_info)
                    .await?;
                let provider = DataSourceScanAdapter::into_pinned_provider(
                    Arc::clone(&data_source),
                    table_source,
                );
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
            };
            (current_schema, table_display)
        } else {
            let Some(format) = captured.format_required.as_deref() else {
                return Ok(());
            };
            let table_display = format!("{}.`{}`", format, captured.paths.join(","));
            let data_source = data_source_registry.get_data_source(format)?;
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
                snapshot_pins: None,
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

fn not_format_table_error(name: &str, format: &str) -> PlanServiceError {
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

fn quote_names<S: AsRef<str>>(names: impl IntoIterator<Item = S>) -> String {
    names
        .into_iter()
        .map(|name| quote_name_if_needed(name.as_ref()))
        .collect::<Vec<_>>()
        .join(".")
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
        .chain(std::iter::once(VARIANT_METADATA_MARKER_KEY))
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

async fn resolve_table_function_source(
    op: &mut PlanningOperation,
    scope_id: u32,
    site: u32,
    arguments: Option<&sail_plan_core::graph::ExpressionFragment>,
    argument_names: &[Option<String>],
    name: &[String],
) -> PlanServiceResult<ResolvedSourcePayload> {
    // Follow the centralized candidate precedence from `FunctionResolver` rather than duplicating
    // namespace shadowing rules in table-function resolution.
    let lookup_plan = op.kernels.plan_function_lookup(name, None, false, None);
    for step in lookup_plan {
        match step {
            sail_plan_backend::registry::FunctionLookupStep::CatalogFunction {
                raw_name,
                canonical_name,
            } => {
                if let Ok(manager) = op.context.extension::<CatalogManager>()
                    && let Ok(Some(func)) = manager
                        .get_function(&raw_name)
                        .or_else(|_| manager.get_function(&canonical_name))
                    && let Some(unresolved) = func
                        .inner()
                        .downcast_ref::<sail_python_udf::udf::pyspark_unresolved_udf::PySparkUnresolvedUDF>()
                    && matches!(
                        unresolved.eval_type(),
                        PySparkUdfType::Table | PySparkUdfType::ArrowTable | PySparkUdfType::ArrowUdtf
                    )
                {
                    let inline = HostTableUdf {
                        function_name: canonical_name,
                        deterministic: unresolved.deterministic(),
                        return_type: unresolved.output_type().cloned(),
                        eval_type: unresolved.eval_type(),
                        command: unresolved.command().to_vec(),
                        python_version: unresolved.python_version().to_string(),
                        arguments: arguments.cloned().map(Box::new),
                        argument_names: argument_names.to_vec(),
                    };
                    return resolve_inline_udtf_extension(op, scope_id, site, &inline).await;
                }
            }
            sail_plan_backend::registry::FunctionLookupStep::Builtin(discovered) => {
                if discovered.canonical_name == "range"
                    && argument_names.iter().all(Option::is_none)
                    && let Some(range) = arguments.and_then(try_resolve_range_from_fragment)
                {
                    let mut fragment =
                        PlanGraph::from_empty(op.plan_context(), false, Origin::none());
                    let rel = fragment
                        .add_relation(Relation::new(RelationKind::Range(range), Origin::none()))
                        .map_err(|e| {
                            PlanServiceError::InvalidInput(format!("failed to build range: {e:?}"))
                        })?;
                    fragment.set_relation_root(rel).map_err(|e| {
                        PlanServiceError::InvalidInput(format!("failed to set range root: {e:?}"))
                    })?;
                    return Ok(ResolvedSourcePayload::View(ExternalViewDescription {
                        fragment: Box::new(fragment),
                        alias: None,
                        column_names: Vec::new(),
                        view_identity: None,
                    }));
                }
                if discovered.capabilities.is_generator {
                    let mut fragment =
                        PlanGraph::from_empty(op.plan_context(), false, Origin::none());
                    let empty_id = fragment
                        .add_relation_detached(Relation::new(
                            RelationKind::Empty(Empty {
                                produce_one_row: true,
                            }),
                            Origin::none(),
                        ))
                        .map_err(PlanBackendError::from)?;
                    let imported_args = match arguments {
                        Some(arg_frag) => fragment
                            .import_expression_fragment(arg_frag, &[], None)
                            .map_err(PlanBackendError::from)?,
                        None => Vec::new(),
                    };
                    let mut call_args = Vec::with_capacity(imported_args.len());
                    for (idx, expression) in imported_args.into_iter().enumerate() {
                        let arg_name = match argument_names.get(idx).and_then(|n| n.as_deref()) {
                            Some(n) => {
                                Some(fragment.intern_symbol(n).map_err(PlanBackendError::from)?)
                            }
                            None => None,
                        };
                        call_args.push(sail_plan_core::graph::CallArgument {
                            name: arg_name,
                            expression,
                        });
                    }
                    let name_syms = name
                        .iter()
                        .map(|part| fragment.intern_symbol(part))
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(PlanBackendError::from)?;
                    let call_expr = fragment
                        .build_named_call(
                            name_syms,
                            call_args,
                            false,
                            false,
                            Some(true),
                            None,
                            None,
                            Vec::new(),
                            Origin::none(),
                        )
                        .map_err(PlanBackendError::from)?;
                    let proj_id = fragment
                        .add_relation_detached(Relation::new(
                            RelationKind::Project(Project {
                                input: empty_id,
                                items: vec![SelectItem::Expression {
                                    expression: call_expr,
                                    alias: None,
                                    metadata: None,
                                }],
                            }),
                            Origin::none(),
                        ))
                        .map_err(PlanBackendError::from)?;
                    fragment
                        .set_relation_root(proj_id)
                        .map_err(PlanBackendError::from)?;
                    return Ok(ResolvedSourcePayload::View(ExternalViewDescription {
                        fragment: Box::new(fragment),
                        alias: None,
                        column_names: Vec::new(),
                        view_identity: None,
                    }));
                }
            }
            sail_plan_backend::registry::FunctionLookupStep::InlineUdf(_)
            | sail_plan_backend::registry::FunctionLookupStep::SessionFunction { .. } => {}
        }
    }

    Err(PlanServiceError::Unsupported(format!(
        "table function {} is not yet supported in unified planner",
        name.join(".")
    )))
}

fn try_extract_fragment_i64(
    fragment: &sail_plan_core::graph::ExpressionFragment,
    expr_id: sail_plan_core::graph::ExpressionId,
) -> Option<i64> {
    let expr = fragment.expressions.get(expr_id.0 as usize)?;
    match &expr.kind {
        sail_plan_core::graph::ExpressionKind::Literal(tv) => {
            let vid = tv.value?;
            match fragment.values.get(vid)? {
                sail_plan_core::graph::Value::Int8(v) => Some(i64::from(*v)),
                sail_plan_core::graph::Value::Int16(v) => Some(i64::from(*v)),
                sail_plan_core::graph::Value::Int32(v) => Some(i64::from(*v)),
                sail_plan_core::graph::Value::Int64(v) => Some(*v),
                sail_plan_core::graph::Value::UInt8(v) => Some(i64::from(*v)),
                sail_plan_core::graph::Value::UInt16(v) => Some(i64::from(*v)),
                sail_plan_core::graph::Value::UInt32(v) => Some(i64::from(*v)),
                sail_plan_core::graph::Value::UInt64(v) => i64::try_from(*v).ok(),
                _ => None,
            }
        }
        sail_plan_core::graph::ExpressionKind::Unary {
            operator: sail_plan_core::graph::UnaryOperator::Negate,
            expression,
        } => try_extract_fragment_i64(fragment, *expression).and_then(i64::checked_neg),
        _ => None,
    }
}

fn try_resolve_range_from_fragment(
    fragment: &sail_plan_core::graph::ExpressionFragment,
) -> Option<sail_plan_core::graph::Range> {
    let vals: Vec<i64> = fragment
        .roots
        .iter()
        .map(|&root| try_extract_fragment_i64(fragment, root))
        .collect::<Option<Vec<_>>>()?;
    match vals.as_slice() {
        [end] => Some(sail_plan_core::graph::Range {
            start: 0,
            end: *end,
            step: 1,
            num_partitions: None,
        }),
        [start, end] => Some(sail_plan_core::graph::Range {
            start: *start,
            end: *end,
            step: 1,
            num_partitions: None,
        }),
        [start, end, step] => Some(sail_plan_core::graph::Range {
            start: *start,
            end: *end,
            step: *step,
            num_partitions: None,
        }),
        [start, end, step, num_partitions] => Some(sail_plan_core::graph::Range {
            start: *start,
            end: *end,
            step: *step,
            num_partitions: Some((*num_partitions).max(1) as u32),
        }),
        _ => None,
    }
}

struct DataSourceScanAdapter {
    data_source: Arc<dyn DataSource>,
    table_source: Arc<dyn TableSource>,
}

impl DataSourceScanAdapter {
    fn into_pinned_provider(
        data_source: Arc<dyn DataSource>,
        table_source: Arc<dyn TableSource>,
    ) -> Arc<dyn PinnedScanProvider> {
        if let Ok(provider) = source_as_provider(&table_source) {
            if let Some(stream_provider) = provider
                .downcast_ref::<sail_common_datafusion::streaming::source::StreamSourceTableProvider>(
                )
            {
                return Arc::new(StreamSourceScanAdapter {
                    source: Arc::clone(stream_provider.source()),
                });
            }
            Arc::new(TableProviderScanAdapter::new(provider))
        } else {
            Arc::new(Self {
                data_source,
                table_source,
            })
        }
    }
}

struct StreamSourceScanAdapter {
    source: Arc<dyn sail_common_datafusion::streaming::source::StreamSource>,
}

#[async_trait]
impl PinnedScanProvider for StreamSourceScanAdapter {
    fn schema(&self) -> Arc<arrow_schema::Schema> {
        self.source.data_schema()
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
        filters: &[datafusion_expr::Expr],
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let proj_vec = projection.map(|p| p.to_vec());
        let raw = self
            .source
            .scan(state, proj_vec.as_ref(), filters, None)
            .await?;
        Ok(Arc::new(StreamSourceUnwrapExec::try_new(raw)?))
    }
}

#[async_trait]
impl PinnedScanProvider for DataSourceScanAdapter {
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
        if let Ok(provider) = datafusion::datasource::source_as_provider(&self.table_source)
            && let Some(stream_provider) = provider
                .downcast_ref::<sail_common_datafusion::streaming::source::StreamSourceTableProvider>(
                )
        {
            let proj_vec = projection.map(|p| p.to_vec());
            let raw = stream_provider
                .source()
                .scan(state, proj_vec.as_ref(), filters, None)
                .await?;
            return Ok(Arc::new(StreamSourceUnwrapExec::try_new(raw)?));
        }
        let plan = self
            .data_source
            .create_physical_scan(
                state,
                Arc::clone(&self.table_source),
                projection,
                filters,
                None,
            )
            .await?;
        Ok(plan)
    }
}

/// Lazily unwraps `FlowEvent::Data` batches emitted by a `StreamSource` (such as `rate`),
/// skipping stream markers so standard relational operators (`Filter`, `Limit`, `Union`) can pull
/// from unbounded append-only sources.
#[derive(Debug)]
struct StreamSourceUnwrapExec {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<datafusion::physical_plan::PlanProperties>,
}

impl StreamSourceUnwrapExec {
    fn try_new(input: Arc<dyn ExecutionPlan>) -> datafusion_common::Result<Self> {
        use datafusion::physical_expr::EquivalenceProperties;
        use datafusion::physical_plan::{ExecutionPlanProperties, PlanProperties};
        use sail_common_datafusion::streaming::event::schema::try_from_flow_event_schema;

        let schema = Arc::new(try_from_flow_event_schema(&input.schema())?);
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            input.output_partitioning().clone(),
            input.pipeline_behavior(),
            input.boundedness(),
        ));
        Ok(Self { input, properties })
    }
}

impl datafusion::physical_plan::DisplayAs for StreamSourceUnwrapExec {
    fn fmt_as(
        &self,
        _t: datafusion::physical_plan::DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        write!(f, "StreamSourceUnwrapExec")
    }
}

impl std::fmt::Display for StreamSourceUnwrapExec {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "StreamSourceUnwrapExec")
    }
}

impl ExecutionPlan for StreamSourceUnwrapExec {
    fn name(&self) -> &str {
        "StreamSourceUnwrapExec"
    }

    fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ) -> datafusion_common::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion_common::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        let (Some(child), true) = (children.pop(), children.is_empty()) else {
            return datafusion_common::plan_err!(
                "StreamSourceUnwrapExec expects exactly one child"
            );
        };
        Ok(Arc::new(Self::try_new(child)?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<datafusion::execution::TaskContext>,
    ) -> datafusion_common::Result<datafusion::execution::SendableRecordBatchStream> {
        let raw_stream = self.input.execute(partition, context)?;
        let decoded =
            sail_common_datafusion::streaming::event::encoding::DecodedFlowEventStream::try_new(
                raw_stream,
            )?;
        Ok(Box::pin(UnwrapFlowEventStream {
            schema: self.schema(),
            inner: decoded,
        }))
    }
}

struct UnwrapFlowEventStream {
    schema: arrow_schema::SchemaRef,
    inner: sail_common_datafusion::streaming::event::encoding::DecodedFlowEventStream,
}

impl futures::Stream for UnwrapFlowEventStream {
    type Item = datafusion_common::Result<arrow::record_batch::RecordBatch>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        loop {
            match std::pin::Pin::new(&mut self.inner).poll_next(cx) {
                std::task::Poll::Pending => return std::task::Poll::Pending,
                std::task::Poll::Ready(None) => return std::task::Poll::Ready(None),
                std::task::Poll::Ready(Some(Err(e))) => {
                    return std::task::Poll::Ready(Some(Err(e)));
                }
                std::task::Poll::Ready(Some(Ok(
                    sail_common_datafusion::streaming::event::FlowEvent::Data { batch, .. },
                ))) => {
                    return std::task::Poll::Ready(Some(Ok(batch)));
                }
                std::task::Poll::Ready(Some(Ok(
                    sail_common_datafusion::streaming::event::FlowEvent::Marker(_),
                ))) => continue,
            }
        }
    }
}

impl datafusion::physical_plan::RecordBatchStream for UnwrapFlowEventStream {
    fn schema(&self) -> arrow_schema::SchemaRef {
        Arc::clone(&self.schema)
    }
}

fn option_pairs(options: &[DecodedSourceOption]) -> Vec<(String, String)> {
    options
        .iter()
        .map(|option| (option.key.clone(), option.value.clone()))
        .collect()
}

fn format_temporal_selector_tag(options: &[(String, String)]) -> String {
    if options.is_empty() {
        return String::new();
    }
    let mut out = String::from("|temporal:");
    for (i, (k, v)) in options.iter().enumerate() {
        if i > 0 {
            out.push('&');
        }
        out.push_str(k);
        out.push('=');
        out.push_str(v);
    }
    out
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

const HIDDEN_METADATA_FIELD_KEY: &str = "__sail_hidden_metadata";

fn metadata_selector_tag(metadata_references: &[Vec<String>]) -> String {
    if metadata_references.is_empty() {
        String::new()
    } else {
        format!(":meta={}", metadata_references.len())
    }
}

fn apply_hidden_metadata_columns(
    data_source_registry: &DataSourceRegistry,
    table_source: Arc<dyn TableSource>,
    metadata_references: &[Vec<String>],
    case_sensitive: bool,
) -> PlanServiceResult<(Arc<dyn TableSource>, Vec<String>)> {
    if metadata_references.is_empty() {
        return Ok((table_source, Vec::new()));
    }
    let base_schema = table_source.schema();
    let matches = |a: &str, b: &str| {
        if case_sensitive {
            a == b
        } else {
            a.eq_ignore_ascii_case(b)
        }
    };
    let requested = |name: &str, child: Option<&str>| {
        if base_schema.fields().iter().any(|f| matches(f.name(), name)) {
            return false;
        }
        metadata_references.iter().any(|parts| {
            for split in 0..parts.len() {
                let root = &parts[split];
                if !matches(name, root) {
                    continue;
                }
                let inner = &parts[(split + 1)..];
                if inner.is_empty()
                    || child.is_some_and(|child_name| matches(inner[0].as_str(), child_name))
                {
                    return true;
                }
            }
            false
        })
    };
    for (_, lake) in data_source_registry.lake_sources()? {
        if let Some(scan) = lake.with_metadata_columns(table_source.as_ref(), &requested)? {
            let new_schema = scan.source.schema();
            let hidden = new_schema
                .fields()
                .iter()
                .filter(|f| {
                    !base_schema
                        .fields()
                        .iter()
                        .any(|bf| matches(bf.name(), f.name()))
                })
                .map(|f| f.name().clone())
                .collect::<Vec<_>>();
            return Ok((scan.source, hidden));
        }
    }
    Ok((table_source, Vec::new()))
}

fn build_external_description(
    pinned: &PinnedSource,
) -> PlanServiceResult<ExternalSourceDescription> {
    build_external_description_with_hidden(pinned, &[])
}

fn build_external_description_with_hidden(
    pinned: &PinnedSource,
    hidden_columns: &[String],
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
    let arrow_schema = if hidden_columns.is_empty() {
        Arc::clone(&pinned.arrow_schema)
    } else {
        let fields = pinned
            .arrow_schema
            .fields()
            .iter()
            .map(|f| {
                if hidden_columns.iter().any(|h| h == f.name()) {
                    let mut meta = f.metadata().clone();
                    meta.insert(HIDDEN_METADATA_FIELD_KEY.to_string(), "true".to_string());
                    Arc::new(f.as_ref().clone().with_metadata(meta))
                } else {
                    Arc::clone(f)
                }
            })
            .collect::<Vec<_>>();
        Arc::new(arrow_schema::Schema::new_with_metadata(
            fields,
            pinned.arrow_schema.metadata().clone(),
        ))
    };
    let schema = schema_from_arrow(&mut symbols, &mut data_types, arrow_schema.as_ref())?;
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
