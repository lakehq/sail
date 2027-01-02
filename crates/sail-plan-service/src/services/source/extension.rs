// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Schema};
use async_trait::async_trait;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::{DataSource as _, DataSourceExec};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::SessionState;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr, ProjectionExprs};
use datafusion::physical_plan::{ExecutionPlan, Partitioning, RangePartitioning};
use datafusion_common::config::TableParquetOptions;
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion_common::{
    Result as DataFusionResult, ScalarValue, Statistics, internal_datafusion_err,
    plan_datafusion_err,
};
use sail_cache::remote_checkpoint::RemoteCheckpointRegistry;
use sail_common::udf::PySparkUdfType;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::udf::StreamUDF;
use sail_physical_plan::map_partitions::MapPartitionsExec;
use sail_physical_plan::remote_checkpoint::CheckpointDataSource;
use sail_plan_analyzer::analysis::{
    CommandResolutionAction, ExternalSchemaDescription, ResolvedSourcePayload,
};
use sail_plan_backend::arrow::schema_from_arrow;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::kernel::build_physical_expression;
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{
    CommandEffects, Empty, Origin, PlanGraph, PlanRoot, Project, Relation, RelationKind,
    SelectItem, SymbolTable,
};
use sail_python_udf::cereal::pyspark_udf::PySparkUdfPayload;
use sail_python_udf::cereal::pyspark_udtf::PySparkUdtfPayload;
use sail_python_udf::config::PySparkUdfConfig;
use sail_python_udf::get_udf_name;
use sail_python_udf::udf::pyspark_map_iter_udf::{PySparkMapIterKind, PySparkMapIterUDF};
use sail_python_udf::udf::pyspark_udtf::{PySparkUDTF, PySparkUdtfKind};

use crate::compile;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{
    ExtensionHandle, HostExtension, HostTableUdf, HostUdfKind, PlanningOperation,
};
use crate::services::function::{ConstantEvalOutcome, evaluate_constant_expression};

pub(in crate::services::source) async fn resolve_relation_extension(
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
            let checkpoint_registry = op.context.extension::<RemoteCheckpointRegistry>()?;
            let descriptor = checkpoint_registry.get(&relation_id)?.ok_or_else(|| {
                PlanServiceError::InvalidInput(format!(
                    "remote checkpoint relation does not exist: {relation_id}"
                ))
            })?;
            let logical_schema = Arc::clone(&descriptor.logical_schema);
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(RemoteCheckpointScanBuilder {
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
                result: None,
                schema_bindings: Vec::new(),
                dynamic_expressions: Vec::new(),
                insert_mode_override: None,
                defer_command_expressions: false,
                insert_defaults: None,
                action: CommandResolutionAction::Keep,
                effects: CommandEffects::read_only(),
                skipped: false,
                executable_inputs: None,
                requires_driver_handle: false,
                physical_requirements: None,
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
                DataType::Struct(fields) => Arc::new(Schema::new(fields)),
                _ => {
                    return Err(PlanServiceError::InvalidInput(
                        "MapPartitions UDF output type must be struct".to_string(),
                    ));
                }
            };
            let map_kind = match eval_type {
                PySparkUdfType::MapPandasIter => PySparkMapIterKind::Pandas,
                PySparkUdfType::MapArrowIter => PySparkMapIterKind::Arrow,
                _ => {
                    return Err(PlanServiceError::InvalidInput(
                        "only MapPandasIter or MapArrowIter UDF is supported in MapPartitions"
                            .to_string(),
                    ));
                }
            };
            let udf_config = Arc::clone(&op.config.pyspark_udf_config);
            let payload = PySparkUdfPayload::build(
                &python_version,
                &command,
                eval_type,
                &[0],
                &[],
                &[],
                &udf_config,
            )
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(MapPartitionsBuilder {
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
                result: None,
                schema_bindings: Vec::new(),
                dynamic_expressions: Vec::new(),
                insert_mode_override: None,
                defer_command_expressions: false,
                insert_defaults: None,
                action: CommandResolutionAction::Keep,
                effects: CommandEffects::read_only(),
                skipped: false,
                executable_inputs: None,
                requires_driver_handle: false,
                physical_requirements: None,
            }))
        }
        HostExtension::Unsupported { kind } => Err(PlanServiceError::Unsupported(format!(
            "relation extension {kind} is not yet supported in unified planner"
        ))),
    }
}

pub(in crate::services::source) async fn resolve_inline_udtf_extension(
    op: &mut PlanningOperation,
    scope_id: u32,
    site: u32,
    udtf: &HostTableUdf,
) -> PlanServiceResult<ResolvedSourcePayload> {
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
    let empty_schema = Arc::new(Schema::empty());
    let needs_literal_probes = udtf.return_type.is_none();

    let arg_count = udtf.arguments.as_ref().map_or(0, |f| f.roots.len());
    let mut physical_args = Vec::with_capacity(arg_count);
    let mut input_names = Vec::with_capacity(arg_count);
    let mut input_types = Vec::with_capacity(arg_count);
    let mut input_fields = Vec::with_capacity(arg_count);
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

        let analyzed = Box::pin(compile::analyze(&mut arg_op, proj_graph)).await?;
        let graph = analyzed.graph();
        let PlanRoot::Relation(root) = graph.root() else {
            return Err(PlanServiceError::InvalidInput(
                "invalid UDTF argument plan".to_string(),
            ));
        };
        let Some(relation) = graph.relation(root) else {
            return Err(PlanServiceError::InvalidInput(
                "invalid UDTF argument relation".to_string(),
            ));
        };
        let RelationKind::Project(proj) = &relation.kind else {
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
            let field = phys
                .return_field(empty_schema.as_ref())
                .map_err(PlanBackendError::from)?;
            let dt = field.data_type().clone();
            let name = alias
                .and_then(|sym| graph.symbols().get(sym))
                .map(ToString::to_string)
                .unwrap_or_else(|| format!("arg_{idx}"));
            let input_field = Arc::new(field.as_ref().clone().with_name(name.clone()));
            let lit = if needs_literal_probes {
                match evaluate_constant_expression(
                    graph,
                    *expression,
                    arg_op.kernels.as_ref(),
                    &arg_op.registry,
                ) {
                    ConstantEvalOutcome::Value(s) => Some(s),
                    ConstantEvalOutcome::NotFoldable => None,
                    ConstantEvalOutcome::Error(err) => {
                        return Err(err);
                    }
                }
            } else {
                None
            };
            physical_args.push(phys);
            input_names.push(name);
            input_types.push(dt);
            input_fields.push(input_field);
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
                &input_fields,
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
        input_fields,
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
    let map_exec: Arc<dyn ExecutionPlan> = Arc::new(MapPartitionsExec::new(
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
        result: None,
        schema_bindings: Vec::new(),
        dynamic_expressions: Vec::new(),
        insert_mode_override: None,
        defer_command_expressions: false,
        insert_defaults: None,
        action: CommandResolutionAction::Keep,
        effects: CommandEffects::read_only(),
        skipped: false,
        executable_inputs: None,
        requires_driver_handle: false,
        physical_requirements: None,
    }))
}

struct MapPartitionsBuilder {
    kind: PySparkMapIterKind,
    name: String,
    payload: Vec<u8>,
    output_schema: Arc<Schema>,
    config: Arc<PySparkUdfConfig>,
}

#[async_trait]
impl PinnedPlanBuilder for MapPartitionsBuilder {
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
        let udf = PySparkMapIterUDF::new(
            self.kind,
            self.name.clone(),
            self.payload.clone(),
            input_names,
            Arc::clone(&self.output_schema),
            Arc::clone(&self.config),
        );
        Ok(Arc::new(MapPartitionsExec::new(
            input,
            Arc::new(udf),
            Arc::clone(&self.output_schema),
        )))
    }
}

struct RemoteCheckpointScanBuilder {
    relation_id: String,
    logical_schema: Arc<Schema>,
}

#[async_trait]
impl PinnedPlanBuilder for RemoteCheckpointScanBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let checkpoint_registry = state.extension::<RemoteCheckpointRegistry>()?;
        let descriptor = checkpoint_registry.get(&self.relation_id)?.ok_or_else(|| {
            plan_datafusion_err!("checkpoint relation is not available: {}", self.relation_id)
        })?;
        let remap_expr = |expr: Arc<dyn PhysicalExpr>,
                          schema: &Schema|
         -> DataFusionResult<Arc<dyn PhysicalExpr>> {
            expr.transform_down(|node| {
                let Some(col) = node.downcast_ref::<Column>() else {
                    return Ok(Transformed::no(node));
                };
                let field = schema.fields().get(col.index()).ok_or_else(|| {
                    internal_datafusion_err!("checkpoint column {} out of bounds", col.index())
                })?;
                Ok(Transformed::yes(
                    Arc::new(Column::new(field.name(), col.index())) as Arc<dyn PhysicalExpr>,
                ))
            })
            .data()
        };
        let remap_ordering =
            |ordering: &LexOrdering, schema: &Schema| -> DataFusionResult<LexOrdering> {
                let exprs = ordering
                    .iter()
                    .map(|sort| {
                        Ok(PhysicalSortExpr::new(
                            remap_expr(Arc::clone(&sort.expr), schema)?,
                            sort.options,
                        ))
                    })
                    .collect::<DataFusionResult<Vec<_>>>()?;
                LexOrdering::new(exprs)
                    .ok_or_else(|| internal_datafusion_err!("empty checkpoint ordering"))
            };
        let output_partitioning = match &descriptor.output_partitioning {
            Partitioning::RoundRobinBatch(n) => Partitioning::RoundRobinBatch(*n),
            Partitioning::Hash(exprs, n) => Partitioning::Hash(
                exprs
                    .iter()
                    .map(|e| remap_expr(Arc::clone(e), self.logical_schema.as_ref()))
                    .collect::<DataFusionResult<Vec<_>>>()?,
                *n,
            ),
            Partitioning::Range(range) => Partitioning::Range(RangePartitioning::try_new(
                remap_ordering(range.ordering(), self.logical_schema.as_ref())?,
                range.split_points().to_vec(),
            )?),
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
                    let row_count = usize::try_from(partition.row_count)
                        .map_err(|_| plan_datafusion_err!("checkpoint row count is too large"))?;
                    let batch = RecordBatch::try_new_with_options(
                        Arc::clone(&descriptor.storage_schema),
                        vec![],
                        &RecordBatchOptions::new().with_row_count(Some(row_count)),
                    )?;
                    Ok(vec![batch])
                })
                .collect::<DataFusionResult<Vec<_>>>()?;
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
                        statistics.num_rows =
                            Precision::Exact(usize::try_from(partition.row_count).map_err(
                                |_| plan_datafusion_err!("checkpoint row count is too large"),
                            )?);
                        Ok(PartitionedFile::new(file.location.to_string(), file.size)
                            .with_statistics(Arc::new(statistics)))
                    })
                    .into_iter()
                    .collect::<DataFusionResult<Vec<_>>>()?;
                Ok(FileGroup::new(files))
            })
            .collect::<DataFusionResult<Vec<_>>>()?;
        let total_rows = descriptor
            .partitions
            .iter()
            .try_fold(0_u64, |total, p| total.checked_add(p.row_count))
            .ok_or_else(|| plan_datafusion_err!("checkpoint row count overflow"))?;
        let mut statistics = Statistics::new_unknown(descriptor.storage_schema.as_ref());
        statistics.num_rows = Precision::Exact(
            usize::try_from(total_rows)
                .map_err(|_| plan_datafusion_err!("checkpoint row count is too large"))?,
        );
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
                    internal_datafusion_err!(
                        "checkpoint Parquet source rejected its column projection"
                    )
                })?;
        Ok(Arc::new(DataSourceExec::new(Arc::new(
            CheckpointDataSource::new(projected_source, output_partitioning),
        ))))
    }
}

struct PrebuiltExecutionPlanBuilder {
    plan: Arc<dyn ExecutionPlan>,
}

#[async_trait]
impl PinnedPlanBuilder for PrebuiltExecutionPlanBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::clone(&self.plan))
    }
}
