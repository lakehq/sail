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
use crate::diagnostics::OriginMap;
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
                volatile: false,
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
                volatile: false,
                skipped: false,
                executable_inputs: None,
                requires_driver_handle: false,
                physical_requirements: None,
            }))
        }
        HostExtension::GroupMap { udf, num_groups } => {
            let HostUdfKind::Python {
                output_type,
                eval_type,
                command,
                python_version,
            } = udf.kind
            else {
                return Err(PlanServiceError::InvalidInput(
                    "GroupMap requires a Python UDF".to_string(),
                ));
            };
            let output_fields = match output_type {
                DataType::Struct(fields) => fields,
                _ => {
                    return Err(PlanServiceError::InvalidInput(
                        "GroupMap UDF output type must be struct".to_string(),
                    ));
                }
            };
            if !matches!(
                eval_type,
                PySparkUdfType::GroupedMapPandas
                    | PySparkUdfType::GroupedMapArrow
                    | PySparkUdfType::GroupedMapPandasIter
                    | PySparkUdfType::GroupedMapArrowIter
            ) {
                return Err(PlanServiceError::InvalidInput(
                    "only GroupedMapArrow/GroupedMapPandas and iterator variants are supported in GroupedMap"
                        .to_string(),
                ));
            }
            let is_pandas = matches!(
                eval_type,
                PySparkUdfType::GroupedMapPandas | PySparkUdfType::GroupedMapPandasIter
            );
            let is_iter = matches!(
                eval_type,
                PySparkUdfType::GroupedMapPandasIter | PySparkUdfType::GroupedMapArrowIter
            );
            let output_schema = Arc::new(Schema::new(output_fields.clone()));
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(GroupMapBuilder {
                function_name: udf.function_name,
                deterministic: udf.deterministic,
                is_distinct: udf.is_distinct,
                eval_type,
                command,
                python_version,
                output_fields,
                num_groups,
                is_pandas,
                is_iter,
                config: Arc::clone(&op.config.pyspark_udf_config),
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
                volatile: !udf.deterministic,
                skipped: false,
                executable_inputs: None,
                requires_driver_handle: false,
                physical_requirements: None,
            }))
        }
        HostExtension::CoGroupMap { udf, num_groups } => {
            if udf.is_distinct {
                return Err(PlanServiceError::InvalidInput(
                    "distinct CoGroupMap UDF".to_string(),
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
                    "CoGroupMap requires a Python UDF".to_string(),
                ));
            };
            let output_fields = match output_type {
                DataType::Struct(fields) => fields,
                _ => {
                    return Err(PlanServiceError::InvalidInput(
                        "GroupMap UDF output type must be struct".to_string(),
                    ));
                }
            };
            if !matches!(
                eval_type,
                PySparkUdfType::CogroupedMapPandas | PySparkUdfType::CogroupedMapArrow
            ) {
                return Err(PlanServiceError::InvalidInput(
                    "only CoGroupedMapPandas/CoGroupedMapArrow UDF is supported in co-group map"
                        .to_string(),
                ));
            }
            let is_pandas = matches!(eval_type, PySparkUdfType::CogroupedMapPandas);
            let output_schema = Arc::new(Schema::new(output_fields.clone()));
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(CoGroupMapBuilder {
                function_name: udf.function_name,
                deterministic: udf.deterministic,
                eval_type,
                command,
                python_version,
                output_fields,
                num_groups,
                is_pandas,
                config: Arc::clone(&op.config.pyspark_udf_config),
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
                volatile: !udf.deterministic,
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
    use datafusion::physical_expr::ScalarFunctionExpr;
    use datafusion::physical_plan::joins::CrossJoinExec;
    use datafusion_expr::ScalarUDF;
    use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;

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

    let table_argument_count = udtf.table_arguments.iter().filter(|t| t.is_some()).count();
    if table_argument_count > 1 && !op.config.tvf_allow_multiple_table_arguments {
        return Err(PlanServiceError::DataFusion(
            datafusion_common::DataFusionError::Plan(format!(
                "[TABLE_VALUED_FUNCTION_TOO_MANY_TABLE_ARGUMENTS] There are too many table \
                 arguments for table-valued function. It allows one table argument, but got: \
                 {table_argument_count}. If you want to allow it, please set \
                 \"spark.sql.tvf.allowMultipleTableArguments.enabled\" to \"true\""
            )),
        ));
    }

    let kwargs: Vec<Option<String>> = udtf.argument_names.clone();
    let empty_schema = Arc::new(Schema::empty());
    let needs_literal_probes = udtf.return_type.is_none();

    type ScalarArgEntry = (Arc<dyn PhysicalExpr>, String, DataType, Option<ScalarValue>);
    let mut scalar_entries: Vec<ScalarArgEntry> = Vec::new();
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
            let dt = phys
                .data_type(empty_schema.as_ref())
                .map_err(PlanBackendError::from)?;
            let name = alias
                .and_then(|sym| graph.symbols().get(sym))
                .map(ToString::to_string)
                .unwrap_or_else(|| format!("arg_{idx}"));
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
            scalar_entries.push((phys, name, dt, lit));
        }
    }

    let total_args = kwargs.len().max(scalar_entries.len());
    let mut physical_args = Vec::with_capacity(total_args);
    let mut input_names = Vec::with_capacity(total_args);
    let mut input_types = Vec::with_capacity(total_args);
    let mut arg_literals: Vec<Option<ScalarValue>> = Vec::with_capacity(total_args);
    let mut argument_is_tables: Vec<bool> = Vec::with_capacity(total_args);

    let mut base_plan: Option<Arc<dyn ExecutionPlan>> = None;
    let mut scalar_iter = scalar_entries.into_iter();
    let config_options = Arc::new(op.context.state().config_options().as_ref().clone());
    for arg_idx in 0..total_args {
        if let Some(Some(table_graph)) = udtf.table_arguments.get(arg_idx) {
            let child_op =
                op.child_with_pinned_resources_for_operation(table_graph.context().operation_id);
            let built = Box::pin(crate::execute::build_graph_with_operation(
                child_op,
                OriginMap::new(),
                (**table_graph).clone(),
            ))
            .await?;
            let table_exec = built.plan;
            let table_schema = table_exec.schema();
            let offset = base_plan.as_ref().map_or(0, |p| p.schema().fields().len());
            base_plan = Some(match base_plan {
                None => table_exec,
                Some(prev) => Arc::new(CrossJoinExec::new(prev, table_exec)),
            });
            let field_names: Vec<String> = table_schema
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            let col_exprs: Vec<Arc<dyn PhysicalExpr>> = table_schema
                .fields()
                .iter()
                .enumerate()
                .map(|(i, f)| Arc::new(Column::new(f.name(), offset + i)) as Arc<dyn PhysicalExpr>)
                .collect();
            let struct_dt = DataType::Struct(table_schema.fields().clone());
            let struct_field = Arc::new(arrow_schema::Field::new(
                format!("table_{arg_idx}"),
                struct_dt.clone(),
                false,
            ));
            let struct_udf = Arc::new(ScalarUDF::from(StructFromFields::new(field_names)));
            let struct_expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
                "struct",
                struct_udf,
                col_exprs,
                struct_field,
                Arc::clone(&config_options),
            ));
            physical_args.push(struct_expr);
            input_names.push(format!("table_{arg_idx}"));
            input_types.push(struct_dt);
            arg_literals.push(None);
            argument_is_tables.push(true);
        } else if let Some((phys, name, dt, lit)) = scalar_iter.next() {
            physical_args.push(phys);
            input_names.push(name);
            input_types.push(dt);
            arg_literals.push(lit);
            argument_is_tables.push(false);
        }
    }

    let udf_config = Arc::clone(&op.config.pyspark_udf_config);
    let resolved_return_type = match &udtf.return_type {
        Some(rt) => rt.clone(),
        None => PySparkUdtfPayload::analyze(
            &udtf.python_version,
            &udtf.command,
            udtf.eval_type,
            &input_types,
            &arg_literals,
            &kwargs,
            &argument_is_tables,
            udf_config.arrow_use_large_var_types,
        )
        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?,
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

    let base: Arc<dyn ExecutionPlan> =
        base_plan.unwrap_or_else(|| Arc::new(PlaceholderRowExec::new(empty_schema)));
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
        volatile: !udtf.deterministic,
        skipped: false,
        executable_inputs: None,
        requires_driver_handle: false,
        physical_requirements: None,
    }))
}

struct GroupMapBuilder {
    function_name: String,
    deterministic: bool,
    is_distinct: bool,
    eval_type: PySparkUdfType,
    command: Vec<u8>,
    python_version: String,
    output_fields: arrow_schema::Fields,
    num_groups: usize,
    is_pandas: bool,
    is_iter: bool,
    config: Arc<PySparkUdfConfig>,
}

fn build_group_map_offsets(num_values: usize, num_groups: usize) -> Vec<usize> {
    let mut offsets = Vec::with_capacity(2 + num_groups + num_values);
    offsets.push(1 + num_groups + num_values);
    offsets.push(num_groups);
    for g in 0..num_groups {
        offsets.push(num_values + g);
    }
    for v in 0..num_values {
        offsets.push(v);
    }
    offsets
}

fn unnest_struct_list_plan(
    input: Arc<dyn ExecutionPlan>,
    list_col_idx: usize,
    output_fields: &arrow_schema::Fields,
    config: &datafusion::config::ConfigOptions,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_expr::ScalarFunctionExpr;
    use datafusion::physical_expr::expressions::Literal;
    use datafusion::physical_plan::unnest::{ListUnnest, UnnestExec};
    use datafusion_common::UnnestOptions;

    let input_schema = input.schema();
    let list_col_name = "__sail_gm_out".to_string();
    let only_list: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![ProjectionExpr::new(
            Arc::new(Column::new(
                input_schema.field(list_col_idx).name(),
                list_col_idx,
            )),
            list_col_name.clone(),
        )],
        input,
    )?);
    let elem_struct = DataType::Struct(output_fields.clone());
    let unnest_schema = Arc::new(Schema::new(vec![arrow_schema::Field::new(
        list_col_name.clone(),
        elem_struct,
        true,
    )]));
    let unnested: Arc<dyn ExecutionPlan> = Arc::new(UnnestExec::new(
        only_list,
        vec![ListUnnest {
            index_in_input_schema: 0,
            depth: 1,
        }],
        Vec::new(),
        unnest_schema,
        UnnestOptions::default().with_preserve_nulls(false),
    )?);
    let get_field_udf = datafusion::functions::core::get_field();
    let struct_col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(&list_col_name, 0));
    let mut proj_exprs = Vec::with_capacity(output_fields.len());
    for f in output_fields.iter() {
        let field_name_lit: Arc<dyn PhysicalExpr> =
            Arc::new(Literal::new(ScalarValue::Utf8(Some(f.name().clone()))));
        let out_field = Arc::new(f.as_ref().clone().with_nullable(true));
        let expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
            "get_field",
            Arc::clone(&get_field_udf),
            vec![Arc::clone(&struct_col), field_name_lit],
            out_field,
            Arc::new(config.clone()),
        ));
        proj_exprs.push(ProjectionExpr::new(expr, f.name().clone()));
    }
    let projected: Arc<dyn ExecutionPlan> =
        Arc::new(ProjectionExec::try_new(proj_exprs, unnested)?);
    sail_plan_backend::finalize::finalize_provider_execution_plan(projected, config)
}

#[async_trait]
impl PinnedPlanBuilder for GroupMapBuilder {
    async fn build(
        &self,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        use datafusion::physical_expr::aggregate::AggregateExprBuilder;
        use datafusion::physical_plan::aggregates::{
            AggregateExec, AggregateMode, PhysicalGroupBy,
        };
        use datafusion_expr::AggregateUDF;
        use sail_python_udf::udf::pyspark_group_map_udf::{
            PySparkGroupMapMode, PySparkGroupMapUDF,
        };

        let Some(input) = inputs.into_iter().next() else {
            return Err(PlanBackendError::Admission(
                "GroupMap requires one input plan".to_string(),
            ));
        };
        let input_schema = input.schema();
        let total_cols = input_schema.fields().len();
        if total_cols < self.num_groups {
            return Err(PlanBackendError::DataFusion(
                datafusion_common::DataFusionError::Internal(
                    "GroupMap input schema has fewer columns than grouping expressions".to_string(),
                ),
            ));
        }
        let num_values = total_cols - self.num_groups;
        let input_names: Vec<String> = input_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let input_types: Vec<DataType> = input_schema
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        let offsets = build_group_map_offsets(num_values, self.num_groups);
        let payload = PySparkUdfPayload::build(
            &self.python_version,
            &self.command,
            self.eval_type,
            &offsets,
            &input_types,
            &[],
            &self.config,
        )
        .map_err(|e| {
            PlanBackendError::DataFusion(datafusion_common::DataFusionError::Execution(
                e.to_string(),
            ))
        })?;
        let udf_output_type = DataType::List(Arc::new(arrow_schema::Field::new_list_field(
            DataType::Struct(self.output_fields.clone()),
            false,
        )));
        let udf_name = get_udf_name(&self.function_name, &payload);
        let udaf = PySparkGroupMapUDF::new(
            udf_name.clone(),
            payload,
            self.deterministic,
            input_names,
            input_types,
            udf_output_type,
            PySparkGroupMapMode {
                is_pandas: self.is_pandas,
                is_iter: self.is_iter,
            },
            Arc::clone(&self.config),
        );
        let group_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = (0..self.num_groups)
            .map(|g| {
                let idx = num_values + g;
                let name = input_schema.field(idx).name().clone();
                (
                    Arc::new(Column::new(&name, idx)) as Arc<dyn PhysicalExpr>,
                    name,
                )
            })
            .collect();
        let arg_exprs: Vec<Arc<dyn PhysicalExpr>> = (0..total_cols)
            .map(|idx| {
                Arc::new(Column::new(input_schema.field(idx).name(), idx)) as Arc<dyn PhysicalExpr>
            })
            .collect();
        let mut agg_builder =
            AggregateExprBuilder::new(Arc::new(AggregateUDF::from(udaf)), arg_exprs)
                .schema(Arc::clone(&input_schema))
                .alias(udf_name);
        if self.is_distinct {
            agg_builder = agg_builder.distinct();
        }
        let agg_expr = Arc::new(agg_builder.build()?);
        let agg: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(group_exprs),
            vec![agg_expr],
            vec![None],
            input,
            input_schema,
        )?);
        unnest_struct_list_plan(
            agg,
            self.num_groups,
            &self.output_fields,
            state.config_options(),
        )
    }
}

struct CoGroupMapBuilder {
    function_name: String,
    deterministic: bool,
    eval_type: PySparkUdfType,
    command: Vec<u8>,
    python_version: String,
    output_fields: arrow_schema::Fields,
    num_groups: usize,
    is_pandas: bool,
    config: Arc<PySparkUdfConfig>,
}

#[async_trait]
impl PinnedPlanBuilder for CoGroupMapBuilder {
    async fn build(
        &self,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        use datafusion::physical_expr::ScalarFunctionExpr;
        use datafusion::physical_expr::aggregate::AggregateExprBuilder;
        use datafusion::physical_plan::aggregates::{
            AggregateExec, AggregateMode, PhysicalGroupBy,
        };
        use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, PartitionMode};
        use datafusion_common::{JoinType, NullEquality};
        use datafusion_expr::{AggregateUDF, ScalarUDF};
        use sail_python_udf::udf::pyspark_batch_collector::PySparkBatchCollectorUDF;
        use sail_python_udf::udf::pyspark_cogroup_map_udf::PySparkCoGroupMapUDF;

        let mut iter = inputs.into_iter();
        let (Some(left), Some(right)) = (iter.next(), iter.next()) else {
            return Err(PlanBackendError::Admission(
                "CoGroupMap requires two input plans".to_string(),
            ));
        };

        let collect_side = |side: Arc<dyn ExecutionPlan>,
                            alias: &str|
         -> PlanBackendResult<(
            Arc<dyn ExecutionPlan>,
            Vec<DataType>,
            Vec<String>,
            Vec<usize>,
        )> {
            let schema = side.schema();
            let total = schema.fields().len();
            if total < self.num_groups {
                return Err(PlanBackendError::DataFusion(
                    datafusion_common::DataFusionError::Internal(
                        "CoGroupMap input schema has fewer columns than grouping expressions"
                            .to_string(),
                    ),
                ));
            }
            let num_values = total - self.num_groups;
            let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
            let types: Vec<DataType> = schema
                .fields()
                .iter()
                .map(|f| f.data_type().clone())
                .collect();
            let offsets = build_group_map_offsets(num_values, self.num_groups);
            let udaf = PySparkBatchCollectorUDF::new(types.clone(), names.clone());
            let group_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = (0..self.num_groups)
                .map(|g| {
                    let idx = num_values + g;
                    let name = schema.field(idx).name().clone();
                    (
                        Arc::new(Column::new(&name, idx)) as Arc<dyn PhysicalExpr>,
                        name,
                    )
                })
                .collect();
            let arg_exprs: Vec<Arc<dyn PhysicalExpr>> = (0..total)
                .map(|idx| {
                    Arc::new(Column::new(schema.field(idx).name(), idx)) as Arc<dyn PhysicalExpr>
                })
                .collect();
            let agg_expr = Arc::new(
                AggregateExprBuilder::new(Arc::new(AggregateUDF::from(udaf)), arg_exprs)
                    .schema(Arc::clone(&schema))
                    .alias(alias)
                    .build()?,
            );
            let agg: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
                AggregateMode::Single,
                PhysicalGroupBy::new_single(group_exprs),
                vec![agg_expr],
                vec![None],
                side,
                schema,
            )?);
            Ok((agg, types, names, offsets))
        };

        let (left_agg, left_types, left_names, left_offsets) =
            collect_side(left, "__sail_cgm_left")?;
        let (right_agg, right_types, right_names, right_offsets) =
            collect_side(right, "__sail_cgm_right")?;

        let joined: Arc<dyn ExecutionPlan> = if self.num_groups == 0 {
            Arc::new(CrossJoinExec::new(left_agg, right_agg))
        } else {
            let left_schema = left_agg.schema();
            let right_schema = right_agg.schema();
            let on: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)> = (0..self.num_groups)
                .map(|g| {
                    (
                        Arc::new(Column::new(left_schema.field(g).name(), g))
                            as Arc<dyn PhysicalExpr>,
                        Arc::new(Column::new(right_schema.field(g).name(), g))
                            as Arc<dyn PhysicalExpr>,
                    )
                })
                .collect();
            Arc::new(HashJoinExec::try_new(
                left_agg,
                right_agg,
                on,
                None,
                &JoinType::Full,
                None,
                PartitionMode::Auto,
                NullEquality::NullEqualsNothing,
                false,
            )?)
        };

        let offsets: Vec<usize> = left_offsets.into_iter().chain(right_offsets).collect();
        let payload = PySparkUdfPayload::build(
            &self.python_version,
            &self.command,
            self.eval_type,
            &offsets,
            &[],
            &[],
            &self.config,
        )
        .map_err(|e| {
            PlanBackendError::DataFusion(datafusion_common::DataFusionError::Execution(
                e.to_string(),
            ))
        })?;
        let mapper_output_type = DataType::List(Arc::new(arrow_schema::Field::new_list_field(
            DataType::Struct(self.output_fields.clone()),
            false,
        )));
        let udf_name = get_udf_name(&self.function_name, &payload);
        let udf = PySparkCoGroupMapUDF::try_new(
            udf_name.clone(),
            payload,
            self.deterministic,
            left_types,
            left_names,
            right_types,
            right_names,
            mapper_output_type.clone(),
            self.is_pandas,
            Arc::clone(&self.config),
        )?;
        let joined_schema = joined.schema();
        let left_col_idx = self.num_groups;
        let right_col_idx = self.num_groups * 2 + 1;
        let left_col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(
            joined_schema.field(left_col_idx).name(),
            left_col_idx,
        ));
        let right_col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(
            joined_schema.field(right_col_idx).name(),
            right_col_idx,
        ));
        let out_field = Arc::new(arrow_schema::Field::new(
            udf_name.clone(),
            mapper_output_type,
            true,
        ));
        let mapper_expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
            &udf_name,
            Arc::new(ScalarUDF::from(udf)),
            vec![left_col, right_col],
            out_field,
            Arc::new(state.config_options().as_ref().clone()),
        ));
        let mapped: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![ProjectionExpr::new(mapper_expr, udf_name)],
            joined,
        )?);
        unnest_struct_list_plan(mapped, 0, &self.output_fields, state.config_options())
    }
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
        let source = sail_common_datafusion::scan::with_parquet_options(
            ParquetSource::new(TableSchema::from(Arc::clone(&descriptor.storage_schema))),
            parquet_options,
        );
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
